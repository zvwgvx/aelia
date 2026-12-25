use super::*;

impl<E: EnginePort> Controller<E> {
    /// Boot over an owned canonical store. Fails if the store belongs to a
    /// different entity, or if the adopted cognitive row cannot be read
    /// truthfully (missing/corrupt surfaces `Unavailable` via the kernel).
    pub fn boot(
        config: ControllerConfig,
        store: SqliteStore,
        engine: E,
    ) -> Result<Self, StateKernelError> {
        let now = store.current_state()?.updated_at;
        Self::boot_at(config, store, engine, now)
    }

    pub fn boot_at(
        config: ControllerConfig,
        mut store: SqliteStore,
        engine: E,
        now: u64,
    ) -> Result<Self, StateKernelError> {
        if store.entity() != &config.entity || config.deadline_ms == 0 {
            return Err(StateKernelError::Unavailable);
        }
        let current = store.current_state()?;
        store
            .identity_projection()
            .map_err(|_| StateKernelError::Unavailable)?;
        let paused = store
            .controller_paused()
            .map_err(|_| StateKernelError::Unavailable)?;
        store
            .recover_platform_deliveries()
            .map_err(|_| StateKernelError::Unavailable)?;
        store
            .recover_local_presentations(now.max(current.updated_at))
            .map_err(|_| StateKernelError::Unavailable)?;
        store
            .recover_model_refreshes()
            .map_err(|_| StateKernelError::Unavailable)?;
        store
            .recover_volatile_attempts(now.max(current.updated_at))
            .map_err(|_| StateKernelError::Unavailable)?;
        let last_decision = store
            .last_participation()
            .map_err(|_| StateKernelError::Unavailable)?
            .map(|record| record.decision);
        let cognition = config.cognition.clone();
        let mut lifecycle = Lifecycle::new(false);
        lifecycle
            .begin_recovery()
            .map_err(|_| StateKernelError::Unavailable)?;
        let availability = engine_availability(&engine);
        lifecycle
            .finish_recovery(availability)
            .map_err(|_| StateKernelError::Unavailable)?;
        if paused {
            lifecycle
                .pause()
                .map_err(|_| StateKernelError::Unavailable)?;
        }
        Ok(Self {
            config,
            store,
            dynamics: CognitiveDynamics::new(cognition.clone()),
            scheduler: CognitiveScheduler::new(cognition),
            executive: Executive,
            engine: Some(engine),
            engine_available: availability.engine,
            engine_busy: false,
            pending_engine: None,
            working: VecDeque::new(),
            pending_local_reply: None,
            pending_attention: None,
            memory_read_bindings: Vec::new(),
            memory: None,
            lifecycle,
            quiet_until: None,
            last_decision,
            last_tick_turn: None,
            deferred: VecDeque::new(),
        })
    }

    pub fn pause(&mut self) -> Result<(), ControllerError> {
        if self.lifecycle.state() != LifecycleState::Paused {
            self.lifecycle
                .pause()
                .map_err(|_| ControllerError::InvalidInput)?;
        }
        let result = self
            .store
            .set_controller_paused(true)
            .map_err(ControllerError::from);
        self.note_failure(&result);
        result
    }

    pub fn resume(&mut self) -> Result<(), ControllerError> {
        if self.lifecycle.state() == LifecycleState::Ready {
            return Ok(());
        }
        let recovered = (|| {
            self.store.storage_health()?;
            self.store.set_controller_paused(false)?;
            Ok::<(), ControllerError>(())
        })();
        self.note_failure(&recovered);
        recovered?;
        self.lifecycle
            .begin_recovery()
            .map_err(|_| ControllerError::InvalidInput)?;
        let health = self.current_availability();
        self.lifecycle
            .finish_recovery(health)
            .map_err(|_| ControllerError::Store(CommitError::Unavailable))
    }

    pub fn health(&self) -> &'static str {
        match self.lifecycle.state() {
            LifecycleState::Booting => "booting",
            LifecycleState::Recovering => "recovering",
            LifecycleState::Paused => "paused",
            LifecycleState::Draining => "draining",
            LifecycleState::Stopped => "stopped",
            LifecycleState::Ready if self.lifecycle.allows(Capability::LocalText) => "ready",
            LifecycleState::Ready | LifecycleState::Degraded => "degraded",
        }
    }

    pub fn admits_observation(&self) -> bool {
        self.lifecycle.allows(Capability::LocalText)
    }

    pub(crate) fn lifecycle_state(&self) -> LifecycleState {
        self.lifecycle.state()
    }

    pub(crate) fn admits_reasoning(&self) -> bool {
        self.lifecycle.allows(Capability::Reasoning)
    }

    pub(super) fn current_availability(&self) -> Availability {
        self.engine.as_ref().map_or(
            Availability {
                canonical_store: true,
                authority: true,
                engine: self.engine_available && !self.engine_busy,
            },
            engine_availability,
        )
    }
    pub(crate) fn stop(&mut self) {
        if self.lifecycle.drain().is_ok() {
            let _ = self.lifecycle.stop();
        }
    }

    pub(super) fn require_ready(&self) -> Result<(), ControllerError> {
        if self.lifecycle.state() == LifecycleState::Paused {
            return Err(ControllerError::Paused);
        }
        if !self.admits_observation() {
            return Err(CommitError::Unavailable.into());
        }
        Ok(())
    }
    pub(super) fn note_failure<T>(&mut self, result: &Result<T, ControllerError>) {
        if matches!(
            result,
            Err(ControllerError::State(StateKernelError::Unavailable)
                | ControllerError::Store(CommitError::Unavailable))
        ) {
            self.lifecycle.update_health(Availability::default());
        }
    }
    pub fn tick(&mut self, now_ms: u64) -> TickOutcome {
        self.tick_with_decision_pending(now_ms, false)
    }

    pub(crate) fn tick_with_decision_pending(&mut self, now_ms: u64, pending: bool) -> TickOutcome {
        self.last_tick_turn = None;
        if !self.admits_observation() && self.lifecycle.state() != LifecycleState::Paused {
            return TickOutcome::Degraded;
        }
        let deadlines = self
            .store
            .expire_local_presentations(now_ms)
            .map_err(ControllerError::from)
            .and_then(|_| {
                self.store
                    .expire_tasks(now_ms)
                    .map_err(ControllerError::from)
            })
            .and_then(|_| {
                self.store
                    .expire_goals(now_ms)
                    .map_err(|error| ControllerError::Store(error.into()))
            });
        self.note_failure(&deadlines);
        if deadlines.is_err() || self.lifecycle.state() == LifecycleState::Paused {
            return TickOutcome::Degraded;
        }
        let result = self
            .store
            .maintain_storage()
            .map_err(ControllerError::from)
            .and_then(|_| {
                if pending {
                    self.expire_working(now_ms);
                    Ok(TickOutcome::Idle)
                } else {
                    self.tick_inner(now_ms)
                }
            });
        self.note_failure(&result);
        result.unwrap_or(TickOutcome::Degraded)
    }

    pub(super) fn semantic_dispatch_pending(&self, now: u64) -> bool {
        self.pending_attention
            .as_ref()
            .is_some_and(|(_, _, proposal)| {
                proposal.expires_at.is_some_and(|deadline| now < deadline)
            })
    }

    pub(super) fn tick_inner(&mut self, now_ms: u64) -> Result<TickOutcome, ControllerError> {
        if self.engine_busy
            || self.pending_engine.is_some()
            || self.semantic_dispatch_pending(now_ms)
        {
            return Ok(TickOutcome::Idle);
        }
        let current = self.store.current_state()?;
        let now = now_ms.max(current.updated_at);
        let proposal = self.dynamics.decay(&current, now);
        let decayed = changed(&current, &proposal);
        if decayed {
            StateKernel::new(&mut self.store, self.config.cognition.clone())
                .apply(proposal, now)?;
        }
        self.expire_working(now);
        self.deferred.retain(|entry| entry.expires_at > now);
        if let Some(pending) = self.store.next_defer()?
            && pending.decision.revisit_at.is_some_and(|due| now >= due)
        {
            let id = &pending.decision.decision_id;
            let entry = self.deferred.iter().find(|entry| &entry.decision_id == id);
            let contents = entry.map(|entry| {
                (
                    entry.social.clone(),
                    entry.text.clone(),
                    entry.authority,
                    entry.memory_query.clone(),
                    entry.chat_session,
                    entry.terminal,
                    entry.disclosure.clone(),
                    entry.deadline,
                    entry.expires_at,
                )
            });
            let (
                social,
                text,
                authority,
                memory_query,
                chat_session,
                terminal,
                disclosure,
                deadline,
                deferred_text_expiry,
            ) = match contents {
                Some((
                    social,
                    text,
                    authority,
                    query,
                    session,
                    terminal,
                    disclosure,
                    deadline,
                    expiry,
                )) => (
                    social,
                    Some(text),
                    authority,
                    query,
                    session,
                    terminal,
                    disclosure,
                    deadline,
                    Some(expiry),
                ),
                None => (
                    SocialContext {
                        speaker: None,
                        addressed_entity: None,
                        audience: pending.decision.audience,
                        message: pending.message,
                    },
                    None,
                    InputAuthority::Local,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                ),
            };
            let turn = Turn {
                social,
                text: text.as_deref(),
                origin: Origin::External,
                authority,
                evidence: id,
                source_key: None,
                deadline,
                closes_defer: Some(id),
                checkpoint: None,
                memory_query: memory_query.as_deref(),
                chat_session,
                terminal,
                decision: pending
                    .decision
                    .context_ref
                    .as_deref()
                    .filter(|context| context.starts_with("cds-context:"))
                    .map(|_| Err(aelia_domain::InferenceFailureKind::Cancelled)),
                disclosure: disclosure.as_ref(),
                deferred_text_expiry,
            };
            let started = std::time::Instant::now();
            let outcome = self.evaluate_turn(turn, || {
                now.saturating_add(started.elapsed().as_millis() as u64)
            })?;
            let disposition = if outcome.decision.outcome == DecisionOutcome::Respond {
                TickOutcome::Responded
            } else {
                TickOutcome::Deferred
            };
            self.last_tick_turn = Some((outcome, terminal));
            return Ok(disposition);
        }
        let governor = aelia_core::resource_governor::ResourceGovernor::default();
        let review_budget = ExecutionBudget {
            max_output_tokens: 0,
            max_wall_ms: 1,
            requires_engine: false,
        };
        if let Some(goal) = self.store.next_goal_review(now)?
            && governor.decide(
                self.store.task_usage(false)?,
                aelia_core::resource_governor::WorkClass::Background(review_budget),
            ) == aelia_core::resource_governor::ResourceDecision::Admit
        {
            let snapshot = self.store.state_snapshot()?;
            let current = snapshot.state();
            if let Some((candidate, mut proposal)) =
                self.scheduler.review_pending_goals(current, &goal, now)
            {
                proposal.attention_scope = AttentionScope::Unattributed;
                let mut decision = ParticipationDecision::new(
                    DecisionOutcome::Act,
                    DecisionReason::PendingGoals,
                    None,
                    Audience::Unknown,
                    false,
                    None,
                );
                decision.decision_id = self.next_decision_id()?;
                decision.trigger_refs = candidate.evidence_refs.clone();
                decision.evidence_refs = candidate.evidence_refs;
                decision.rationale_factors = vec![DecisionFactor::new(candidate.reason)];
                decision.expiry = Some(candidate.expires_at);
                decision.state_revision = current
                    .revision
                    .checked_add(1)
                    .ok_or(CommitError::Unavailable)?;
                decision.identity_revision = self.store.identity_revision()?;
                self.store.commit_participation(ParticipationCommit {
                    decision: &decision,
                    proposal: Some(&proposal),
                    snapshot: &snapshot,
                    cognition: &self.config.cognition,
                    now_ms: now,
                    source_key: None,
                    message: None,
                    policy_revision: None,
                    closes_defer: None,
                    reviewed_goal: Some(&goal),
                    task_deadline: None,
                    task_budget: None,
                    checkpoint: None,
                })?;
                self.last_decision = Some(decision);
                return Ok(TickOutcome::Acted);
            }
        }
        Ok(if decayed {
            TickOutcome::Observed
        } else {
            TickOutcome::Idle
        })
    }
}
