use super::*;
use crate::runtime::memory::{RecallSender, RecallSink};

impl<E: EnginePort> Controller<E> {
    pub(crate) fn take_engine(&mut self) -> Option<E> {
        self.engine.take()
    }

    pub(crate) fn take_engine_work(
        &mut self,
    ) -> Option<(EngineRequest, IngestOutcome, Option<String>)> {
        self.pending_engine.take()
    }

    pub(crate) fn authorize_engine_dispatch(
        &self,
        request: &EngineRequest,
        now: u64,
    ) -> Result<(), ControllerError> {
        self.require_ready()?;
        let stale = ControllerError::Task(TransitionError::StaleAttempt);
        let record = self
            .store
            .task(request.attempt.task_id)?
            .ok_or_else(|| stale.clone())?;
        let context = record.context.ok_or_else(|| stale.clone())?;
        if request.entity != self.config.entity
            || record.state != TaskState::Running
            || record.attempt != request.attempt.attempt_id
            || record.fence != request.attempt.fence
            || record.deadline != request.deadline_unix_ms
            || context.context_ref.as_deref() != Some(request.context_ref.as_str())
            || context.identity_revision != request.identity_revision
            || context.state_revision != request.state_revision
            || context.budget.max_output_tokens != request.max_output_tokens
            || self.store.identity_revision()? != request.identity_revision
            || self.store.current_state()?.revision != request.state_revision
        {
            return Err(stale);
        }
        if now >= record.deadline {
            return Err(ControllerError::Task(TransitionError::DeadlineExpired));
        }
        Ok(())
    }
    pub(super) fn execute_local(
        &mut self,
        task: TaskId,
        (social, text): (&SocialContext, &str),
        options: LocalTurnOptions<'_>,
        now: u64,
        mut clock: impl FnMut() -> u64,
        outcome: &mut IngestOutcome,
    ) -> Result<(), ControllerError> {
        use aelia_core::context::{ContextBuilder, Scope, WorkingContextItem};
        let LocalTurnOptions {
            memory_query,
            chat_session,
            ..
        } = options;
        let record = self
            .store
            .task_record_for_decision(&outcome.decision.decision_id)?
            .filter(|record| record.id == task)
            .ok_or(CommitError::Unavailable)?;
        let context = record.context.ok_or(CommitError::Unavailable)?;
        let identity = self
            .store
            .identity_projection()
            .map_err(|_| CommitError::Unavailable)?;
        let state = self.store.current_state()?;
        if identity.revision != context.identity_revision
            || state.revision != context.state_revision
        {
            self.store.task_command(TaskCommand::Cancel { task })?;
            return Err(ControllerError::Task(TransitionError::StaleAttempt));
        }
        let identity_text = match aelia_core::identity::PersonaView::at_revision(
            &identity,
            &self.config.entity,
            context.identity_revision,
        )
        .ok()
        .and_then(|view| view.render_for(RouteId::AgentPrimary))
        {
            Some(text) => text,
            None => {
                self.store.task_command(TaskCommand::Cancel { task })?;
                return Err(CommitError::Unavailable.into());
            }
        };
        if !self.current_availability().engine {
            self.store.task_command(TaskCommand::Cancel { task })?;
            outcome.status = LocalTurnStatus::Degraded;
            outcome.engine_error =
                Some("Reasoning is unavailable: no verified engine is active.".into());
            return Ok(());
        }
        let mut evidence = Vec::new();
        let mut scope = Scope::new(self.config.entity.as_str(), "local");
        let TaskOutcome::Claimed(attempt) =
            self.store.task_command(TaskCommand::Claim { task, now })?
        else {
            return Err(CommitError::Unavailable.into());
        };
        if let Some(query) = memory_query {
            let Some((binding, mut memory)) = self.memory.take() else {
                self.settle_cognition(
                    outcome,
                    attempt,
                    (AttemptResult::Failed, None),
                    now,
                    None,
                    None,
                )?;
                return Err(ControllerError::InvalidInput);
            };
            scope = Scope::new(self.config.entity.as_str(), &binding.bank);
            let budget = aelia_domain::MemoryReadBudget {
                max_bytes: self.config.context_bytes / 2,
                ..aelia_domain::MemoryReadBudget::RECALL
            };
            let result =
                self.investigate_memory(attempt, memory.as_mut(), &binding, query, budget, || {
                    clock().max(now)
                });
            self.memory = Some((binding, memory));
            match result {
                Ok(matches) if !matches.is_empty() => {
                    evidence = matches;
                }
                _ => {
                    self.settle_cognition(
                        outcome,
                        attempt,
                        (AttemptResult::Failed, None),
                        clock().max(now),
                        None,
                        None,
                    )?;
                    outcome.status = LocalTurnStatus::Degraded;
                    outcome.engine_error = Some("Required scoped memory was unavailable.".into());
                    return Ok(());
                }
            }
        }
        let base_rules = aelia_core::context::prompts::LOCAL_REASONING.rules;
        let attention_scope =
            AttentionScope::for_conversation(context.scope.as_ref(), &outcome.decision.audience);
        let attention = state.attention_for(&attention_scope);
        let decision_backed = context
            .context_ref
            .as_deref()
            .is_some_and(|id| id.starts_with("cds-context:"));
        let mut rules = if decision_backed {
            let guidance = if outcome
                .decision
                .rationale_factors
                .iter()
                .any(|factor| factor.as_str() == "cds-deep-reasoning:true")
            {
                "Analyze the substantive problem and check the answer before drafting."
            } else {
                "Use a direct conversational draft; do not re-evaluate participation."
            };
            let focus = attention
                .and_then(|attention| attention.focus_topic.as_ref())
                .filter(|topic| self.config.decision_public_topics.contains(topic));
            let focus_salience = attention
                .zip(focus)
                .map_or(0.0, |(attention, topic)| attention.salience_of(topic));
            let focus = focus.map_or("none", String::as_str);
            format!(
                "{base_rules}\nExecutive has already admitted this reply. Write the reply draft as plain text in the current speaker's language, without social classification or protocol fields. {guidance}\nAdopted state: valence={:.2}; arousal={:.2}; public_focus={focus}; focus_salience={focus_salience:.2}. Use this to guide continuity and tone, not as facts about the speaker or as a reason to ignore the current subject.",
                state.affect.valence, state.affect.arousal,
            )
        } else if self.config.semantic_dialogue {
            let goal_due = self.store.next_goal_review(now)?.is_some();
            let focus = attention
                .and_then(|attention| attention.focus_topic.as_deref())
                .filter(|name| valid_semantic_topic(name));
            let focus_salience = attention
                .zip(focus)
                .map_or(0.0, |(attention, topic)| attention.salience_of(topic));
            let topics: Vec<_> = attention
                .into_iter()
                .flat_map(|attention| &attention.salience)
                .filter(|(name, _)| valid_semantic_topic(name))
                .take(aelia_core::cognition::MAX_SEMANTIC_TOPICS)
                .map(|(name, strength)| format!("{name}:{strength:.2}"))
                .collect();
            let focus = focus.unwrap_or("none");
            format!(
                "{base_rules}\n{}\nAdopted state: valence={:.2}; arousal={:.2}; focus={focus}; focus_salience={focus_salience:.2}; goal_review_due={goal_due}; tracked_topics={}.\nFor exact echo requests the JSON reply field must contain only the requested text. Attention is a hint for continuity, not a reason to ignore a new subject.",
                aelia_core::context::prompts::SOCIAL_DIALOGUE.rules,
                state.affect.valence,
                state.affect.arousal,
                topics.join(", ")
            )
        } else {
            base_rules.to_owned()
        };
        if outcome
            .decision
            .rationale_factors
            .iter()
            .any(|factor| factor.as_str() == "scoped-recurring-contact")
        {
            rules.push_str("\nPrevious observations establish recurring contact in this exact audience. Avoid needless re-introduction. Do not assume trust, closeness, agreement, or permission to discuss another conversation.");
        }
        let builder = ContextBuilder::new(&rules, &identity_text, identity.revision);
        self.expire_working(now);
        let working: Vec<_> = self
            .working
            .iter()
            .filter(|item| {
                Some(item.session) == chat_session
                    && item.sequence < outcome.sequence
                    && item.scope == context.scope
                    && item
                        .shares_reasoning_audience(&outcome.decision.audience, &self.config.entity)
            })
            .map(|item| WorkingContextItem {
                sequence: item.sequence,
                input: item.input,
                speaker: item.speaker.as_ref().map(ActorId::as_str),
                addressed: item.addressed.as_deref(),
                text: &item.text,
            })
            .collect();
        let prompt = builder
            .build(&scope, &evidence, self.config.context_bytes)
            .and_then(|manifest| {
                if memory_query.is_some() && manifest.evidence().is_empty() {
                    return Err(aelia_core::context::ContextError::RequestBudgetExceeded);
                }
                manifest.render_local_with_working(
                    context.identity_revision,
                    (social.speaker.as_ref(), social.addressed_entity.as_ref()),
                    text,
                    &working,
                    self.config.context_bytes,
                )
            });
        let (system_prompt, prompt) = match prompt {
            Ok(prompt) => prompt,
            Err(_) => {
                self.settle_cognition(
                    outcome,
                    attempt,
                    (AttemptResult::Failed, None),
                    now,
                    None,
                    None,
                )?;
                return Err(ControllerError::Task(TransitionError::InvalidBudget));
            }
        };
        let send_at = if memory_query.is_some() {
            clock().max(now)
        } else {
            now
        };
        if send_at >= record.deadline {
            self.settle_cognition(
                outcome,
                attempt,
                (AttemptResult::Failed, None),
                send_at,
                None,
                None,
            )?;
            return Err(ControllerError::Task(TransitionError::DeadlineExpired));
        }
        let mut request = EngineRequest {
            attempt,
            entity: self.config.entity.clone(),
            session_id: String::new(),
            system_prompt: Some(system_prompt),
            prompt,
            context_ref: context.context_ref.ok_or(CommitError::Unavailable)?,
            identity_revision: context.identity_revision,
            state_revision: context.state_revision,
            deadline_unix_ms: record.deadline,
            max_output_tokens: context.budget.max_output_tokens,
        };
        let Some(engine) = self.engine.as_mut() else {
            if self.pending_engine.is_some() {
                self.settle_cognition(
                    outcome,
                    attempt,
                    (AttemptResult::Failed, None),
                    send_at,
                    None,
                    None,
                )?;
                return Err(CommitError::Busy.into());
            }
            let affect_input = (!decision_backed
                && self.config.semantic_dialogue
                && text.len() <= crate::runtime::cognition::affect::MAX_OBSERVATION_BYTES)
                .then(|| text.to_owned());
            self.pending_engine = Some((request, outcome.clone(), affect_input));
            self.pending_local_reply = Some((attempt, chat_session, options.terminal));
            return Ok(());
        };
        self.pending_local_reply = Some((attempt, chat_session, options.terminal));
        let (output, latency) = execute_engine(engine, &mut request, None);
        self.finish_cognition(attempt, output, latency, clock().max(send_at), outcome)
    }
    pub(crate) fn finish_cognition(
        &mut self,
        attempt: AttemptRef,
        output: Result<EngineResult, ProviderError>,
        call_latency_us: Option<u64>,
        finished: u64,
        outcome: &mut IngestOutcome,
    ) -> Result<(), ControllerError> {
        self.finish_cognition_with_affect(
            attempt,
            output,
            (call_latency_us, None),
            finished,
            outcome,
        )
    }

    pub(crate) fn finish_cognition_with_affect(
        &mut self,
        attempt: AttemptRef,
        output: Result<EngineResult, ProviderError>,
        (call_latency_us, affect): (Option<u64>, Option<aelia_domain::AffectSignal>),
        finished: u64,
        outcome: &mut IngestOutcome,
    ) -> Result<(), ControllerError> {
        let (chat_session, terminal) = self
            .pending_local_reply
            .filter(|(pending, _, _)| *pending == attempt)
            .map(|(_, session, terminal)| {
                self.pending_local_reply = None;
                (session, terminal)
            })
            .unwrap_or_default();
        use LocalTurnStatus::{Degraded, EngineNoOutput, EngineReply, Failed, Uncertain};
        if let Ok(EngineResult::Completed {
            attempt: current, ..
        }) = &output
            && *current == attempt
            && let Some(record) = self.store.task(attempt.task_id)?
            && record.state == TaskState::Running
            && record.attempt == attempt.attempt_id
            && record.fence == attempt.fence
            && finished < record.deadline
            && (!self.admits_observation()
                || self.store.identity_revision()? != outcome.decision.identity_revision
                || self.store.current_state()?.revision != outcome.decision.state_revision)
        {
            self.cancel_cognition(attempt.task_id)?;
            return Err(ControllerError::Task(TransitionError::StaleAttempt));
        }
        use EngineAttemptDiagnostic as Diagnostic;
        let mut diagnostic = None;
        let mut failure_code = None;
        let mut pending_attention = None;
        let (result, status, text, usage) = match output {
            Ok(EngineResult::Completed {
                attempt: current,
                text,
                usage_tokens,
                ..
            }) if current == attempt && text.len() <= self.config.context_bytes => {
                let text = if self.config.semantic_dialogue
                    && !outcome
                        .decision
                        .context_ref
                        .as_deref()
                        .is_some_and(|id| id.starts_with("cds-context:"))
                {
                    let proposal = social_proposal(&text).and_then(|(meaning, reply, topic)| {
                        self.executive
                            .resolve_social(&outcome.decision, meaning)
                            .map(|decision| (decision, reply, topic))
                    });
                    let Some((decision, reply, topic)) = proposal else {
                        self.settle_cognition(
                            outcome,
                            attempt,
                            (
                                AttemptResult::Failed,
                                Some(Diagnostic::InvalidSocialProposal),
                            ),
                            finished,
                            usage_tokens,
                            call_latency_us,
                        )?;
                        outcome.status = Failed;
                        outcome.engine_error = Some("Reasoning returned an invalid social proposal; no reply was delivered.".into());
                        return Ok(());
                    };
                    let attention = if (topic.is_some() || affect.is_some())
                        && decision.outcome != DecisionOutcome::Decline
                        && let Some(task) = self.store.task(attempt.task_id)?
                        && task.state == TaskState::Running
                        && task.attempt == attempt.attempt_id
                        && task.fence == attempt.fence
                        && finished < task.deadline
                    {
                        let current = self.store.current_state()?;
                        let scope = AttentionScope::for_conversation(
                            task.context
                                .as_ref()
                                .ok_or(CommitError::Unavailable)?
                                .scope
                                .as_ref(),
                            &decision.audience,
                        );
                        let topic = topic.map(|topic| SemanticTopic {
                            label: topic.label,
                            priority: topic.priority,
                            addressed: true,
                        });
                        affect
                            .and_then(|signal| {
                                self.dynamics.apply_affect_in_scope(
                                    &current,
                                    topic.as_ref(),
                                    signal,
                                    &scope,
                                    decision.decision_id.clone(),
                                    finished,
                                )
                            })
                            .or_else(|| {
                                topic.as_ref().and_then(|stimulus| {
                                    self.dynamics.attend_in_scope(
                                        &current,
                                        stimulus,
                                        &scope,
                                        decision.decision_id.clone(),
                                        finished,
                                    )
                                })
                            })
                            .map(|mut proposal| {
                                proposal.expires_at = Some(task.deadline);
                                proposal
                            })
                    } else {
                        None
                    };
                    if reply.is_none() {
                        let record = self.store.settle_social_silence(
                            attempt,
                            finished,
                            usage_tokens,
                            &decision,
                            attention.as_ref().map(|p| (p, &self.config.cognition)),
                        )?;
                        outcome.state_revision = self.store.current_state()?.revision;
                        self.last_decision = Some(record.decision.clone());
                        outcome.sequence = record.sequence;
                        outcome.decision = record.decision;
                        outcome.status = EngineNoOutput;
                        outcome.engine_attempt = Some(SettledEngineAttempt {
                            attempt_id: attempt.attempt_id,
                            fence: attempt.fence,
                            usage_tokens,
                            call_latency_us,
                        });
                        return Ok(());
                    }
                    pending_attention = attention;
                    reply
                } else {
                    (!text.trim().is_empty()).then_some(text)
                };
                let status = if text.is_some() {
                    EngineReply
                } else {
                    EngineNoOutput
                };
                (AttemptResult::LocalComplete, status, text, usage_tokens)
            }
            Ok(EngineResult::Rejected {
                attempt: current, ..
            }) if current == attempt => {
                diagnostic = Some(Diagnostic::Rejected);
                (AttemptResult::Failed, Failed, None, None)
            }
            Ok(EngineResult::TerminalFailure {
                attempt: current,
                failure,
                usage_tokens,
            }) if current == attempt => {
                failure_code = Some(failure.as_str());
                diagnostic = Some(Diagnostic::Terminal(failure));
                match failure {
                    EngineFailure::Cancelled => (
                        AttemptResult::Uncertain,
                        LocalTurnStatus::Fenced,
                        None,
                        usage_tokens,
                    ),
                    EngineFailure::TimedOut => (
                        AttemptResult::Failed,
                        LocalTurnStatus::Timeout,
                        None,
                        usage_tokens,
                    ),
                    _ => (AttemptResult::Failed, Failed, None, usage_tokens),
                }
            }
            Err(ProviderError::InvalidRequest) => {
                diagnostic = Some(Diagnostic::InvalidRequest);
                (AttemptResult::Failed, Failed, None, None)
            }
            Err(ProviderError::Disabled) => {
                diagnostic = Some(Diagnostic::Disabled);
                (AttemptResult::Failed, Degraded, None, None)
            }
            _ => {
                diagnostic = Some(Diagnostic::Uncertain);
                (AttemptResult::Uncertain, Uncertain, None, None)
            }
        };
        if let (Some(terminal), Some(text)) = (terminal, &text) {
            let intent = self.prepare_local_presentation(
                LocalPresentationDraft {
                    decision_id: &outcome.decision.decision_id,
                    terminal,
                    text,
                    engine: Some((attempt, usage)),
                },
                finished,
            );
            let intent = match intent {
                Ok(intent) => intent,
                Err(error) => {
                    self.settle_cognition(
                        outcome,
                        attempt,
                        (AttemptResult::Failed, Some(Diagnostic::PresentationRefused)),
                        finished,
                        usage,
                        call_latency_us,
                    )?;
                    return Err(error);
                }
            };
            if let Some(proposal) = pending_attention {
                self.pending_attention = Some((intent.delivery_id, terminal, proposal));
            }
            outcome.presentation = Some(intent);
            outcome.engine_attempt = Some(SettledEngineAttempt {
                attempt_id: attempt.attempt_id,
                fence: attempt.fence,
                usage_tokens: usage,
                call_latency_us,
            });
        } else {
            self.settle_cognition(
                outcome,
                attempt,
                (result, diagnostic),
                finished,
                usage,
                call_latency_us,
            )?;
        }
        outcome.status = status;
        outcome.local_output = text;
        if terminal.is_none()
            && let (Some(session), Some(text), Some(recipient)) = (
                chat_session,
                &outcome.local_output,
                &outcome.decision.recipient,
            )
        {
            self.remember_working_reply(
                session,
                finished,
                outcome.sequence,
                (
                    recipient,
                    &outcome.decision.audience,
                    self.store
                        .local_chat_scope_for(&outcome.decision.decision_id)?,
                ),
                text,
            );
        }
        if result != AttemptResult::LocalComplete {
            outcome.engine_error = Some(
                failure_code
                    .unwrap_or("Reasoning did not complete for the active attempt.")
                    .into(),
            );
        }
        Ok(())
    }

    fn settle_cognition(
        &mut self,
        outcome: &mut IngestOutcome,
        attempt: AttemptRef,
        (result, diagnostic): (AttemptResult, Option<EngineAttemptDiagnostic>),
        finished: u64,
        usage_tokens: Option<u64>,
        call_latency_us: Option<u64>,
    ) -> Result<(), ControllerError> {
        let settlement = self
            .store
            .settle_engine_attempt(attempt, result, finished, usage_tokens, diagnostic)
            .map_err(ControllerError::from);
        self.note_failure(&settlement);
        settlement?;
        outcome.engine_attempt = Some(SettledEngineAttempt {
            attempt_id: attempt.attempt_id,
            fence: attempt.fence,
            usage_tokens,
            call_latency_us,
        });
        Ok(())
    }
    pub fn cancel_cognition(&mut self, task: TaskId) -> Result<TaskState, ControllerError> {
        let current = self
            .store
            .task(task)?
            .ok_or(ControllerError::Task(TransitionError::UnknownTask))?;
        if current.state != TaskState::Running
            || current
                .context
                .as_ref()
                .is_none_or(|context| !context.budget.requires_engine)
        {
            let TaskOutcome::Transition(state) =
                self.store.task_command(TaskCommand::Cancel { task })?
            else {
                return Err(CommitError::Unavailable.into());
            };
            return Ok(state);
        }
        let previously_running = aelia_domain::AttemptRef {
            task_id: task,
            attempt_id: current.attempt,
            fence: current.fence,
        };
        self.store.task_command(TaskCommand::BeginCancel { task })?;
        let settled = match self
            .engine
            .as_mut()
            .map(|engine| engine.cancel(previously_running))
        {
            Some(Ok(EngineCancelStatus::Cancelled)) => TaskCommand::FinishCancel { task },
            _ => TaskCommand::InterruptCancellation { task },
        };
        let TaskOutcome::Transition(state) = self.store.task_command(settled)? else {
            return Err(CommitError::Unavailable.into());
        };
        Ok(state)
    }

    pub fn local_task_command(
        &mut self,
        command: TaskCommand,
    ) -> Result<TaskOutcome, ControllerError> {
        match &command {
            TaskCommand::Admit { .. }
            | TaskCommand::AdmitBounded { .. }
            | TaskCommand::Claim { .. } => self.require_ready()?,
            TaskCommand::Recover { .. } => return Err(ControllerError::InvalidInput),
            _ => {}
        }
        let result = self
            .store
            .task_command(command)
            .map_err(ControllerError::from);
        self.note_failure(&result);
        result
    }
}

pub(crate) fn execute_engine(
    engine: &mut impl EnginePort,
    request: &mut EngineRequest,
    recall: Option<&RecallSender>,
) -> (Result<EngineResult, ProviderError>, Option<u64>) {
    if !engine_availability(engine).engine {
        return (Err(ProviderError::Disabled), None);
    }
    let started = Instant::now();
    let output = (|| {
        if let Some(session) = engine.prepare_session(request)? {
            request.session_id = session;
        }
        if recall.is_some() {
            engine.execute_with_capabilities(
                request,
                &mut RecallSink {
                    request,
                    requests: recall,
                },
            )
        } else {
            engine.execute(request)
        }
    })();
    (output, Some(elapsed_us(started)))
}

pub fn elapsed_us(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

pub(super) fn engine_availability(engine: &impl EnginePort) -> Availability {
    Availability {
        canonical_store: true,
        authority: true,
        engine: engine.capabilities().allows_transient()
            && matches!(
                engine.health(),
                Ok(EngineHealth::Ready | EngineHealth::Degraded)
            ),
    }
}
