use crate::storage::{
    SqliteStore, TaskCommitError,
    canonical::{goals, social, state, tasks},
    perception::ingress,
};
use aelia_core::{
    executive::goals::FollowUpPlan,
    state::{
        kernel::{StateKernel, StateKernelError},
        social::SocialObservation,
    },
    tasks::TransitionError,
};
use aelia_domain::{
    CheckpointTransition, CognitionConfig, CommitError, DecisionOutcome, EntityId, IngressReceipt,
    MessageMetadata, ParticipationDecision, StateProposal, TaskCommand, TaskId, TaskOutcome,
    valid_perception_id,
};
use ingress::{db_error, signed};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ParticipationTiming {
    pub writer_wait: Duration,
    pub transaction: Duration,
    pub commit: Duration,
}

pub struct ParticipationCommit<'a> {
    pub decision: &'a ParticipationDecision,
    pub proposal: Option<&'a StateProposal>,
    pub snapshot: &'a crate::storage::StateSnapshot,
    pub cognition: &'a CognitionConfig,
    pub now_ms: u64,
    pub source_key: Option<&'a str>,
    pub message: Option<&'a MessageMetadata>,
    pub policy_revision: Option<u64>,
    pub closes_defer: Option<&'a str>,
    pub reviewed_goal: Option<&'a str>,
    pub task_deadline: Option<u64>,
    pub task_budget: Option<aelia_domain::ExecutionBudget>,
    pub checkpoint: Option<&'a CheckpointTransition>,
}

pub fn message_source_key(message: &aelia_domain::MessageEvent) -> Option<String> {
    use sha2::{Digest, Sha256};
    let id = message.source_identity.stable_id()?;
    let mut digest = Sha256::new();
    digest.update(b"aelia-message-metadata-v1\0");
    for field in [
        message.scope.platform.as_str(),
        &message.scope.account,
        message.scope.kind.as_str(),
        &message.scope.conversation,
        message.scope.thread.as_deref().unwrap_or_default(),
        message.operation.as_str(),
        id,
    ] {
        digest.update((field.len() as u64).to_le_bytes());
        digest.update(field.as_bytes());
    }
    Some(format!("platform:{:x}", digest.finalize()))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParticipationRecord {
    pub sequence: u64,
    pub decision: ParticipationDecision,
    pub message: Option<MessageMetadata>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ParticipationOutcome {
    pub sequence: u64,
    pub task: Option<TaskId>,
    pub duplicate: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParticipationError {
    Store(CommitError),
    State(StateKernelError),
    Task(TransitionError),
}

impl From<CommitError> for ParticipationError {
    fn from(error: CommitError) -> Self {
        Self::Store(error)
    }
}

impl From<rusqlite::Error> for ParticipationError {
    fn from(error: rusqlite::Error) -> Self {
        db_error(error).into()
    }
}

impl From<StateKernelError> for ParticipationError {
    fn from(error: StateKernelError) -> Self {
        Self::State(error)
    }
}

impl From<TaskCommitError> for ParticipationError {
    fn from(error: TaskCommitError) -> Self {
        match error {
            TaskCommitError::Store(error) => error.into(),
            TaskCommitError::Transition(error) => Self::Task(error),
        }
    }
}

const SELECT_RECORD: &str = "SELECT event_sequence,decision_json,message_json FROM participation";

impl SqliteStore {
    pub fn controller_paused(&self) -> Result<bool, CommitError> {
        self.conn
            .query_row(
                "SELECT paused FROM controller_control WHERE singleton=1",
                [],
                |row| row.get(0),
            )
            .map_err(db_error)
    }

    pub fn set_controller_paused(&mut self, paused: bool) -> Result<(), CommitError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        let changed = tx
            .execute(
                "UPDATE controller_control SET paused=?1 WHERE singleton=1 AND paused<>?1",
                [paused],
            )
            .map_err(db_error)?;
        if changed == 1 {
            append_event(
                &tx,
                &self.entity,
                if paused {
                    "lifecycle.paused"
                } else {
                    "lifecycle.resumed"
                },
                None,
            )?;
        }
        tx.commit().map_err(db_error)
    }

    pub fn recover_volatile_attempts(&mut self, now: u64) -> Result<(), TaskCommitError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tasks::task_in_transaction(&tx, &self.entity, TaskCommand::Recover { now })??;
        let interrupted = tx
            .prepare(
                "SELECT t.task_id FROM tasks t JOIN participation p ON p.decision_id=t.decision
             WHERE t.state='queued' OR (t.state='running' AND t.execution_context IS NULL) ORDER BY t.task_id",
            )?
            .query_map([], |row| row.get::<_, i64>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for id in interrupted {
            tasks::task_in_transaction(
                &tx,
                &self.entity,
                TaskCommand::Cancel {
                    task: TaskId(id as u64),
                },
            )??;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn next_goal_review(&self, now_ms: u64) -> Result<Option<String>, CommitError> {
        self.conn
            .query_row(
                "SELECT goal_id FROM goals WHERE state IN ('active','proposed','suspended')
            AND initiator IS NOT ?2 AND (initiator IS NULL OR review_budget>0) AND (deadline_ms IS NULL OR deadline_ms>?1)
            ORDER BY priority DESC,coalesce(deadline_ms,9223372036854775807),sequence LIMIT 1",
                params![signed(now_ms)?, goals::FOLLOW_UP_INITIATOR],
                |row| row.get(0),
            )
            .optional()
            .map_err(db_error)
    }

    pub fn participation(&self, id: &str) -> Result<Option<ParticipationRecord>, CommitError> {
        self.conn
            .query_row(
                &format!("{SELECT_RECORD} WHERE decision_id=?1"),
                [id],
                decode,
            )
            .optional()
            .map_err(db_error)
    }

    pub fn participation_for_source(
        &self,
        source_key: &str,
    ) -> Result<Option<ParticipationRecord>, CommitError> {
        find_source(&self.conn, source_key)
    }

    pub fn last_participation(&self) -> Result<Option<ParticipationRecord>, CommitError> {
        self.conn
            .query_row(
                &format!("{SELECT_RECORD} ORDER BY event_sequence DESC LIMIT 1"),
                [],
                decode,
            )
            .optional()
            .map_err(db_error)
    }

    pub fn next_defer(&self) -> Result<Option<ParticipationRecord>, CommitError> {
        self.conn.query_row(&format!("{SELECT_RECORD}
            WHERE revisit_at IS NOT NULL AND NOT EXISTS(SELECT 1 FROM participation closed WHERE closed.closes_defer=participation.decision_id)
            ORDER BY revisit_at,event_sequence LIMIT 1"), [], decode).optional().map_err(db_error)
    }

    pub fn last_participation_timing(&self) -> Option<ParticipationTiming> {
        self.participation_timing
    }

    pub fn commit_participation(
        &mut self,
        command: ParticipationCommit<'_>,
    ) -> Result<ParticipationOutcome, ParticipationError> {
        self.commit_with_follow_up(command, None)
    }

    pub fn commit_with_follow_up(
        &mut self,
        command: ParticipationCommit<'_>,
        plan: Option<&FollowUpPlan>,
    ) -> Result<ParticipationOutcome, ParticipationError> {
        self.commit_turn(command, plan, None, None)
    }

    pub fn commit_turn(
        &mut self,
        command: ParticipationCommit<'_>,
        plan: Option<&FollowUpPlan>,
        local_scope: Option<&aelia_domain::ConversationScope>,
        interaction: Option<(&SocialObservation<'_>, Option<u64>)>,
    ) -> Result<ParticipationOutcome, ParticipationError> {
        let result = if self.ingress_prefix.is_some()
            && (command.checkpoint.is_none()
                || command.task_deadline.is_some()
                || command.closes_defer.is_some()
                || command.reviewed_goal.is_some()
                || plan.is_some())
        {
            Err(CommitError::InvalidInput.into())
        } else {
            self.commit_participation_inner(command, plan, local_scope, interaction)
        };
        if result.is_err()
            && let Some(failed) = &mut self.ingress_prefix
        {
            *failed = true;
        }
        result
    }

    fn commit_participation_inner(
        &mut self,
        command: ParticipationCommit<'_>,
        plan: Option<&FollowUpPlan>,
        local_scope: Option<&aelia_domain::ConversationScope>,
        interaction: Option<(&SocialObservation<'_>, Option<u64>)>,
    ) -> Result<ParticipationOutcome, ParticipationError> {
        let decision = command.decision;
        if local_scope.is_some_and(|scope| {
            command.message.is_some()
                || aelia_domain::ConversationScope::local_chat(
                    &scope.conversation,
                    &decision.audience,
                )
                .ok()
                .as_ref()
                    != Some(scope)
        }) || interaction.is_some_and(|(observation, _)| {
            command.source_key.is_none()
                || command.closes_defer.is_some()
                || command
                    .message
                    .map(|message| &message.scope)
                    .or(local_scope)
                    != Some(observation.scope())
        }) {
            return Err(CommitError::InvalidInput.into());
        }
        let conversation_scope = command
            .message
            .map(|message| &message.scope)
            .or(local_scope);
        let attention_scope =
            aelia_domain::AttentionScope::for_conversation(conversation_scope, &decision.audience);
        if command
            .proposal
            .is_some_and(|proposal| proposal.attention_scope != attention_scope)
        {
            return Err(CommitError::InvalidInput.into());
        }
        let local_scope_json = local_scope.map(social::encode_scope).transpose()?;
        let intention = command
            .proposal
            .filter(|proposal| proposal.origin == aelia_domain::ProposalOrigin::SemanticIntention);
        let context = format!(
            "cds-context:{}:{}",
            aelia_core::cognition::decision::FOLLOW_UP_POLICY_REVISION,
            decision.decision_id
        );
        if plan.is_some() != intention.is_some()
            || plan.is_some()
                && (decision.outcome != DecisionOutcome::Observe
                    || decision.needs_reasoning
                    || decision.recipient.is_some()
                    || decision.audience != aelia_domain::Audience::Group
                    || !decision.grant_refs.is_empty()
                    || decision.context_ref.as_deref() != Some(context.as_str())
                    || command
                        .source_key
                        .is_none_or(|key| !key.starts_with("local:"))
                    || command.message.is_some()
                    || command.closes_defer.is_some()
                    || command.reviewed_goal.is_some())
        {
            return Err(CommitError::InvalidInput.into());
        }
        if !valid_perception_id(&decision.decision_id)
            || command
                .source_key
                .is_some_and(|id| !valid_perception_id(id))
            || (decision.outcome == DecisionOutcome::Defer) != decision.revisit_at.is_some()
            || command.task_budget.is_some() != command.task_deadline.is_some()
            || command.task_deadline.is_some()
                && (decision.outcome != DecisionOutcome::Respond || !decision.needs_reasoning)
            || command.message.is_some() != command.policy_revision.is_some()
            || command.message.is_some_and(|message| {
                !message.scope.is_valid() || !valid_perception_id(&message.message_id)
            })
            || command.checkpoint.is_some_and(|checkpoint| {
                command
                    .message
                    .is_none_or(|message| checkpoint.next.account != (&message.scope).into())
            })
        {
            return Err(CommitError::InvalidInput.into());
        }
        self.participation_timing = None;
        let start = Instant::now();
        let tx = if self.conn.is_autocommit() {
            Some(rusqlite::Transaction::new_unchecked(
                &self.conn,
                TransactionBehavior::Immediate,
            )?)
        } else {
            None
        };
        let began = Instant::now();
        let conn = &self.conn;
        ingress::ensure_unpaused(conn)?;
        if let Some(key) = command.source_key
            && let Some(existing) = find_source(conn, key)?
        {
            let task = tasks::read_task_for_decision(conn, &existing.decision.decision_id)?
                .map(|record| record.id);
            if let Some(checkpoint) = command.checkpoint {
                self.admit_storage(1, crate::storage::pressure::WRITE_HEADROOM_BYTES)?;
                ingress::write_checkpoint(conn, checkpoint, IngressReceipt::Duplicate, None)?;
                if tx.is_some() {
                    self.check_storage_commit(crate::storage::pressure::WRITE_HEADROOM_BYTES)?;
                }
            }
            if let Some(tx) = tx {
                tx.commit()?;
            }
            return Ok(ParticipationOutcome {
                sequence: existing.sequence,
                task,
                duplicate: true,
            });
        }
        let needs_delivery =
            command.message.is_some() && decision.outcome == DecisionOutcome::Respond;
        let records = 1
            + u64::from(interaction.is_some())
            + 2 * u64::from(plan.is_some())
            + u64::from(command.proposal.is_some())
            + u64::from(command.task_deadline.is_some())
            + u64::from(command.checkpoint.is_some())
            + if needs_delivery {
                5
            } else if command.task_deadline.is_some() {
                1
            } else {
                0
            };
        self.admit_storage(records, crate::storage::pressure::WRITE_HEADROOM_BYTES)?;
        if let Some(goal) = command.reviewed_goal {
            if decision.outcome != DecisionOutcome::Act
                || command.proposal.is_none_or(|proposal| {
                    proposal.origin != aelia_domain::ProposalOrigin::Intention
                })
            {
                return Err(CommitError::InvalidInput.into());
            }
            let reviewed = conn.execute("UPDATE goals SET review_budget=CASE WHEN initiator IS NULL THEN review_budget ELSE review_budget-1 END
                WHERE goal_id=?1 AND state IN ('active','proposed','suspended') AND initiator IS NOT ?3
                AND (initiator IS NULL OR review_budget>0) AND (deadline_ms IS NULL OR deadline_ms>?2)",
                params![goal,signed(command.now_ms)?,goals::FOLLOW_UP_INITIATOR])?;
            if reviewed != 1 {
                return Err(CommitError::Busy.into());
            }
        }
        if let Some(id) = command.closes_defer {
            let due: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM participation WHERE decision_id=?1 AND revisit_at<=?2
                 AND local_scope_json IS ?3
                 AND NOT EXISTS(SELECT 1 FROM participation closed WHERE closed.closes_defer=?1))",
                params![id, signed(command.now_ms)?, local_scope_json],
                |row| row.get(0),
            )?;
            if !due {
                return Err(CommitError::Busy.into());
            }
        }
        if !command.snapshot.belongs_to(self) {
            return Err(CommitError::EntityMismatch.into());
        }
        let current = command.snapshot.state();
        let (state_revision, identity_revision): (i64, i64) = conn
            .prepare_cached(
                "SELECT state_revision,identity_revision FROM canonical_head WHERE singleton=1",
            )?
            .query_row([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        if signed(current.revision)? != state_revision
            || signed(decision.identity_revision)? != identity_revision
        {
            return Err(CommitError::Busy.into());
        }
        if matches!(plan, Some(FollowUpPlan::Form { .. }))
            && !goals::can_open_follow_up(conn, command.now_ms, command.cognition.scheduler_quota)
                .map_err(CommitError::from)?
        {
            return Err(CommitError::Busy.into());
        }
        let mut sequence = None;
        let revision = if let Some(proposal) = command.proposal {
            let after = StateKernel::project(current, proposal, command.now_ms, command.cognition)?;
            if let Some(FollowUpPlan::Form { topic, priority }) = plan {
                let attention = after
                    .attention_for(&attention_scope)
                    .ok_or(CommitError::InvalidInput)?;
                let salience = attention.salience_of(topic);
                if attention.focus_topic.as_ref() != Some(topic)
                    || !command
                        .cognition
                        .interests
                        .iter()
                        .any(|interest| &interest.topic == topic)
                    || salience < command.cognition.engagement_salience_threshold
                    || (salience * 100.0).round() as u8 != *priority
                {
                    return Err(CommitError::InvalidInput.into());
                }
            }
            if matches!(
                proposal.origin,
                aelia_domain::ProposalOrigin::SemanticAttention
                    | aelia_domain::ProposalOrigin::SemanticAffect
                    | aelia_domain::ProposalOrigin::SemanticIntention
            ) {
                let context = decision
                    .context_ref
                    .as_deref()
                    .ok_or(CommitError::InvalidInput)?;
                let trigger =
                    append_event(conn, &self.entity, "participation.decided", command.message)?;
                conn.execute(
                    "UPDATE events SET context_ref=?1,state_revision=?2 WHERE sequence=?3",
                    params![context, signed(after.revision)?, signed(trigger)?],
                )?;
                sequence = Some(trigger);
            }
            let adoption =
                state::adopt_in_transaction(conn, &self.entity, &after, proposal, command.now_ms)?
                    .ok_or(CommitError::Busy)?;
            if let Some(scope) = conversation_scope {
                social::scope_event(conn, adoption, scope)?;
            }
            if let Some(trigger) = sequence {
                conn.execute(
                    "UPDATE events SET context_ref=(SELECT context_ref FROM events WHERE sequence=?1),
                     causation_id=(SELECT event_id FROM events WHERE sequence=?1) WHERE sequence=?2",
                    params![signed(trigger)?, signed(adoption)?],
                )?;
            }
            after.revision
        } else {
            current.revision
        };
        if decision.state_revision != revision {
            return Err(CommitError::Busy.into());
        }
        let sequence = match sequence {
            Some(sequence) => sequence,
            None => append_event(conn, &self.entity, "participation.decided", command.message)?,
        };
        let decision_json =
            serde_json::to_string(decision).map_err(|_| CommitError::InvalidInput)?;
        let message_json = command
            .message
            .map(serde_json::to_string)
            .transpose()
            .map_err(|_| CommitError::InvalidInput)?;
        conn.prepare_cached(
            "INSERT INTO participation(decision_id,event_sequence,source_key,decision_json,message_json,policy_revision,revisit_at,closes_defer,local_scope_json) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
        )?.execute(
            params![decision.decision_id, signed(sequence)?, command.source_key, decision_json, message_json,
                command.policy_revision.map(|revision| revision.to_le_bytes().to_vec()),
                decision.revisit_at.map(signed).transpose()?, command.closes_defer, local_scope_json],
        )?;
        if let Some(scope) = local_scope {
            social::scope_event(conn, sequence, scope)?;
        }
        if let Some((observation, reciprocal)) = interaction {
            social::record(conn, sequence, observation, reciprocal)?;
        }
        if let Some(plan) = plan {
            let deadline = command
                .now_ms
                .checked_add(
                    command
                        .cognition
                        .quota_window_ms
                        .max(command.cognition.intention_ttl_ms)
                        .saturating_mul(4)
                        .clamp(1, 900_000),
                )
                .ok_or(CommitError::InvalidInput)?;
            goals::adopt_follow_up(conn, &self.entity, plan, sequence, command.now_ms, deadline)
                .map_err(CommitError::from)?;
        }
        let task = if let Some((deadline, budget)) = command.task_deadline.zip(command.task_budget)
        {
            let outcome = tasks::task_in_transaction(
                conn,
                &self.entity,
                TaskCommand::AdmitBounded {
                    decision: decision.decision_id.clone(),
                    deadline,
                    now: command.now_ms,
                    budget,
                },
            )?
            .map_err(ParticipationError::Task)?;
            let TaskOutcome::Admitted(task) = outcome else {
                return Err(CommitError::Unavailable.into());
            };
            Some(task)
        } else {
            None
        };
        if let Some(checkpoint) = command.checkpoint {
            ingress::write_checkpoint(
                conn,
                checkpoint,
                IngressReceipt::AcceptedTransient,
                Some(sequence),
            )?;
        }
        let before_commit = Instant::now();
        let commit = if let Some(tx) = tx {
            self.check_storage_commit(crate::storage::pressure::WRITE_HEADROOM_BYTES)?;
            tx.commit()?;
            before_commit.elapsed()
        } else {
            Duration::ZERO
        };
        self.participation_timing = Some(ParticipationTiming {
            writer_wait: began.duration_since(start),
            transaction: before_commit.duration_since(began),
            commit,
        });
        Ok(ParticipationOutcome {
            sequence,
            task,
            duplicate: false,
        })
    }
}

fn find_source(conn: &Connection, key: &str) -> Result<Option<ParticipationRecord>, CommitError> {
    conn.prepare_cached(
        "SELECT event_sequence,decision_json,message_json FROM participation WHERE source_key=?1",
    )
    .map_err(db_error)?
    .query_row([key], decode)
    .optional()
    .map_err(db_error)
}

fn decode(row: &rusqlite::Row<'_>) -> rusqlite::Result<ParticipationRecord> {
    let sequence: i64 = row.get(0)?;
    let decision: String = row.get(1)?;
    let message: Option<String> = row.get(2)?;
    Ok(ParticipationRecord {
        sequence: u64::try_from(sequence).map_err(|_| rusqlite::Error::InvalidQuery)?,
        decision: serde_json::from_str(&decision).map_err(|_| rusqlite::Error::InvalidQuery)?,
        message: message
            .map(|value| serde_json::from_str(&value))
            .transpose()
            .map_err(|_| rusqlite::Error::InvalidQuery)?,
    })
}

pub(in crate::storage) fn append_event(
    conn: &Connection,
    entity: &EntityId,
    kind: &str,
    message: Option<&MessageMetadata>,
) -> Result<u64, CommitError> {
    let sequence: i64 = conn
        .prepare_cached(
            "UPDATE canonical_head SET sequence=sequence+1 WHERE singleton=1 RETURNING sequence",
        )
        .map_err(db_error)?
        .query_row([], |row| row.get(0))
        .map_err(db_error)?;
    let event_id = format!("{}:{sequence}", entity.as_str());
    let scope = message.map(|message| &message.scope);
    conn.prepare_cached(
        "INSERT INTO events(sequence,event_id,schema_version,kind,source,scope,state_revision,identity_revision,entity_id,
           visibility,conversation_platform,conversation_account,conversation_kind,conversation_id,conversation_thread,occurred_at,observed_at)
         SELECT ?1,?2,1,?3,'core','local',state_revision,identity_revision,entity_id,?4,?5,?6,?7,?8,?9,?10,?11
         FROM canonical_head WHERE singleton=1",
    ).map_err(db_error)?.execute(
        params![sequence, event_id, kind, if scope.is_some() { "private" } else { "local" },
            scope.map(|s| s.platform.as_str()), scope.map(|s| s.account.as_str()), scope.map(|s| s.kind.as_str()),
            scope.map(|s| s.conversation.as_str()), scope.and_then(|s| s.thread.as_deref()),
            message.and_then(|m| m.occurred_at).map(signed).transpose()?, message.map(|m| m.observed_at).map(signed).transpose()?],
    ).map_err(db_error)?;
    u64::try_from(sequence).map_err(|_| CommitError::Unavailable)
}
