use aelia_core::executive::{Executive, Observation, RuntimeView};
use aelia_domain::{
    ActorId, AttemptResult, Audience, CommitError, DecisionReason, EntityId, ParticipationDecision,
    SocialContext, TaskCommand, TaskId, TaskOutcome,
};
use aelia_infra::storage::{SqliteStore, TaskCommitError};

#[derive(Clone)]
pub struct LocalTextInput {
    social: SocialContext,
    text: String,
    relevant: bool,
}

impl LocalTextInput {
    pub fn group(speaker: &str, addressed_entity: Option<&str>, text: &str) -> Self {
        let mut input = Self::unknown_group(addressed_entity, text);
        input.social.speaker = Some(ActorId::new(speaker));
        input
    }

    pub fn unknown_group(addressed_entity: Option<&str>, text: &str) -> Self {
        Self {
            social: SocialContext {
                speaker: None,
                addressed_entity: addressed_entity.map(EntityId::new),
                audience: Audience::Group,
            },
            text: text.to_owned(),
            relevant: true,
        }
    }

    pub fn outside_interests(mut self) -> Self {
        self.relevant = false;
        self
    }
}

pub struct EngineRequest {
    pub identity: EntityId,
    pub task_id: TaskId,
    pub text: String,
}

/// Synchronous, local fixture seam. Production engine transport is not wired in.
pub trait Engine {
    fn execute(&mut self, request: EngineRequest) -> Result<Option<String>, String>;
}

#[derive(Debug)]
pub struct TurnOutcome {
    pub decision: ParticipationDecision,
    pub task_id: Option<TaskId>,
    pub local_output: Option<String>,
    pub engine_error: Option<String>,
}

pub struct Runtime<E> {
    identity: EntityId,
    executive: Executive,
    engine: E,
    next_task: u64,
    quiet_until: Option<u64>,
}

impl<E: Engine> Runtime<E> {
    pub fn new(identity: EntityId, engine: E) -> Self {
        Self {
            identity,
            executive: Executive,
            engine,
            next_task: 0,
            quiet_until: None,
        }
    }

    pub fn quiet_until(&mut self, expiry: u64) {
        self.quiet_until = Some(expiry);
    }

    pub fn handle_text(&mut self, input: LocalTextInput) -> TurnOutcome {
        self.handle_text_at(input, 0)
    }

    /// Local-only integration of participation with durable attempt bookkeeping.
    /// `decision_key` is assigned by the trusted coordinator; raw input and
    /// output remain transient. A duplicate local turn is not replayed.
    pub fn handle_durable_text(
        &mut self,
        store: &mut SqliteStore,
        decision_key: &str,
        input: LocalTextInput,
        now: u64,
        deadline: u64,
    ) -> Result<TurnOutcome, TaskCommitError> {
        let started = std::time::Instant::now();
        self.handle_durable_text_with_clock(store, decision_key, input, deadline, || {
            now.saturating_add(started.elapsed().as_secs())
        })
    }

    pub fn handle_durable_text_with_clock(
        &mut self,
        store: &mut SqliteStore,
        decision_key: &str,
        input: LocalTextInput,
        deadline: u64,
        mut clock: impl FnMut() -> u64,
    ) -> Result<TurnOutcome, TaskCommitError> {
        let now = clock();
        if store.entity() != &self.identity {
            return Err(TaskCommitError::Store(CommitError::EntityMismatch));
        }
        let mut turn = self.decide(&input, now);
        if !turn.decision.needs_reasoning {
            return Ok(turn);
        }
        let TaskOutcome::Admitted(task) = store.task_command(TaskCommand::Admit {
            decision: decision_key.to_owned(),
            deadline,
            now,
        })?
        else {
            return Err(TaskCommitError::Store(CommitError::Unavailable));
        };
        turn.task_id = Some(task);
        if store.task_state(task)? != Some(aelia_domain::TaskState::Queued) {
            return Ok(turn);
        }
        let TaskOutcome::Claimed(attempt) = store.task_command(TaskCommand::Claim { task, now })?
        else {
            return Err(TaskCommitError::Store(CommitError::Unavailable));
        };
        let output = self.engine.execute(EngineRequest {
            identity: self.identity.clone(),
            task_id: task,
            text: input.text,
        });
        let result = if output.is_ok() {
            AttemptResult::LocalComplete
        } else {
            AttemptResult::Failed
        };
        store.task_command(TaskCommand::Complete {
            attempt,
            result,
            now: clock().max(now),
        })?;
        match output {
            Ok(output) => turn.local_output = output,
            Err(error) => turn.engine_error = Some(error),
        }
        Ok(turn)
    }

    pub fn handle_text_at(&mut self, input: LocalTextInput, now: u64) -> TurnOutcome {
        let mut turn = self.decide(&input, now);
        if turn.decision.needs_reasoning {
            self.next_task += 1;
            let task_id = TaskId(self.next_task);
            turn.task_id = Some(task_id);
            match self.engine.execute(EngineRequest {
                identity: self.identity.clone(),
                task_id,
                text: input.text,
            }) {
                Ok(output) => turn.local_output = output,
                Err(error) => turn.engine_error = Some(error),
            }
        }
        turn
    }

    fn decide(&self, input: &LocalTextInput, now: u64) -> TurnOutcome {
        let decision = self.executive.evaluate(
            &Observation {
                social: &input.social,
                text: &input.text,
                relevant: input.relevant,
            },
            &RuntimeView {
                entity: &self.identity,
                now,
                quiet_until: self.quiet_until,
            },
        );
        let mut turn = TurnOutcome {
            decision,
            task_id: None,
            local_output: None,
            engine_error: None,
        };
        if turn.decision.reason == DecisionReason::LocalGreeting {
            turn.local_output = Some("Hello.".to_owned());
        }
        turn
    }
}
