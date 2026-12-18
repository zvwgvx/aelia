use super::*;

struct EngineWork {
    request: aelia_domain::EngineRequest,
    affect_input: Option<String>,
    expires: Instant,
    affect_stop: oneshot::Receiver<()>,
    terminal_connected: Option<watch::Receiver<bool>>,
}

async fn terminal_disconnected(connection: Option<watch::Receiver<bool>>) {
    if let Some(mut connection) = connection {
        let _ = connection.wait_for(|connected| !connected).await;
    } else {
        std::future::pending().await
    }
}

struct EngineCompletion {
    output: Result<aelia_domain::EngineResult, aelia_domain::ProviderError>,
    call_latency_us: Option<u64>,
    available: bool,
    affect: Option<aelia_domain::AffectSignal>,
}

pub(super) struct ActiveCognition {
    pub(super) attempt: aelia_domain::AttemptRef,
    deadline: u64,
    outcome: IngestOutcome,
    pub(super) reply: Option<SyncSender<LocalResult>>,
    pub(super) terminal: Option<LocalTerminal>,
    affect_stop: Option<oneshot::Sender<()>>,
}

impl ActiveCognition {
    fn new(
        request: aelia_domain::EngineRequest,
        affect_input: Option<String>,
        outcome: IngestOutcome,
        (reply, terminal): (Option<SyncSender<LocalResult>>, Option<LocalTerminal>),
        terminal_connected: Option<watch::Receiver<bool>>,
        now: u64,
    ) -> (Self, EngineWork) {
        let deadline = request.deadline_unix_ms;
        let budget = Duration::from_millis(deadline.saturating_sub(now));
        let (stop, affect_stop) = oneshot::channel();
        (
            Self {
                attempt: request.attempt,
                deadline,
                outcome,
                reply,
                terminal,
                affect_stop: Some(stop),
            },
            EngineWork {
                request,
                affect_input: affect_input
                    .filter(|_| terminal.is_none() || terminal_connected.is_some()),
                expires: Instant::now() + budget,
                affect_stop,
                terminal_connected,
            },
        )
    }

    pub(super) fn stop_affect(&mut self) {
        drop(self.affect_stop.take());
    }
}

pub(super) struct CognitionLane {
    jobs: SyncSender<EngineWork>,
    results: Receiver<EngineCompletion>,
    pub(super) active: Option<ActiveCognition>,
    pub(super) late: Option<aelia_domain::AttemptRef>,
    _worker: JoinHandle<()>,
    pub(super) ready: bool,
}

impl CognitionLane {
    pub(super) fn start<E: EnginePort + Send + 'static>(
        mut engine: E,
        recall: Option<RecallSender>,
        evaluator: Option<crate::runtime::cognition::affect::AffectEvaluator>,
    ) -> Result<Self, IngressError> {
        let (jobs, queue) = mpsc::sync_channel::<EngineWork>(1);
        let (complete, results) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("aelia-cognition".into())
            .spawn(move || {
                while let Ok(mut work) = queue.recv() {
                    let (output, call_latency_us) =
                        execute_engine(&mut engine, &mut work.request, recall.as_ref());
                    let affect = match (&evaluator, work.affect_input, &output) {
                        (
                            Some(evaluator),
                            Some(input),
                            Ok(aelia_domain::EngineResult::Completed { attempt, text, .. }),
                        ) if *attempt == work.request.attempt
                            && crate::runtime::controller::affect_eligible(text) =>
                        {
                            evaluator.evaluate(
                                input,
                                work.expires.saturating_duration_since(Instant::now()),
                                async {
                                    tokio::select! {
                                        _ = work.affect_stop => {},
                                        () = terminal_disconnected(work.terminal_connected) => {},
                                    }
                                },
                            )
                        }
                        _ => None,
                    };
                    let available = engine.capabilities().allows_transient()
                        && matches!(
                            engine.health(),
                            Ok(aelia_domain::EngineHealth::Ready
                                | aelia_domain::EngineHealth::Degraded)
                        );
                    if complete
                        .send(EngineCompletion {
                            output,
                            call_latency_us,
                            available,
                            affect,
                        })
                        .is_err()
                    {
                        break;
                    }
                }
            })
            .map_err(|_| IngressError::Unavailable)?;
        Ok(Self {
            jobs,
            results,
            active: None,
            late: None,
            _worker: worker,
            ready: true,
        })
    }
}

impl<E: EnginePort> PerceptionGateway<E> {
    pub(super) fn queue_reassessment(&mut self, now: u64) {
        if self.pending_decision.is_some()
            || self.pending_reassessment.is_some()
            || !self.admission_open.load(Ordering::Acquire)
        {
            return;
        }
        let Some(lane) = &self.decisions else { return };
        let Ok(Some((entry, work))) = self.controller.prepare_reassessment(now) else {
            return;
        };
        let Some(terminal) = self.local_terminals.connection(entry.terminal) else {
            return;
        };
        if !*terminal.borrow() {
            return;
        }
        match lane.submit_within(
            work,
            terminal,
            Duration::from_millis(entry.expires_at.saturating_sub(now)),
        ) {
            Ok(pending) => self.pending_reassessment = Some((entry, pending)),
            Err(error) => {
                eprintln!(
                    "Cognitive reassessment lane unavailable ({error:?}); no semantic decision was adopted."
                );
                self.controller.cancel_reassessment(&entry);
            }
        }
    }

    pub(super) fn service_reassessment(
        &mut self,
        now: u64,
        may_claim: bool,
        report: &mut ExitReport,
    ) -> bool {
        use aelia_domain::InferenceFailureKind as Failure;
        let Some((entry, pending)) = self.pending_reassessment.take() else {
            return false;
        };
        let Some(terminal) = self.local_terminals.connection(entry.terminal) else {
            self.controller.cancel_reassessment(&entry);
            return false;
        };
        let live = terminal.borrow();
        if !may_claim || !*live {
            self.controller.cancel_reassessment(&entry);
            return false;
        }
        let result = if Instant::now() >= pending.deadline || now >= entry.expires_at {
            Err(Failure::Timeout)
        } else {
            match pending.result.try_recv() {
                Ok(result) if self.decision_fence_is_current(&pending) => {
                    result.map_err(|error| error.kind)
                }
                Ok(_) => Err(Failure::Cancelled),
                Err(TryRecvError::Disconnected) => Err(Failure::Unavailable),
                Err(TryRecvError::Empty) => {
                    self.pending_reassessment = Some((entry, pending));
                    return false;
                }
            }
        };
        let outcome = self.controller.finish_reassessment(&entry, now, result);
        self.controller.cancel_reassessment(&entry);
        drop(live);
        if outcome.as_ref().is_ok_and(|turn| turn.task_id.is_some()) {
            return true;
        }
        self.local_terminals.complete(
            &mut self.controller,
            report,
            (None, entry.terminal),
            outcome,
            now,
        );
        false
    }

    fn decision_fence_is_current(&self, pending: &PendingDecision) -> bool {
        self.controller
            .store()
            .current_state()
            .is_ok_and(|state| state.revision == pending.state_revision)
            && self.controller.store().identity_revision() == Ok(pending.identity_revision)
    }

    fn next_local_turn(
        &mut self,
        now: u64,
        local: &Receiver<LocalWork>,
        may_claim: bool,
        report: &mut ExitReport,
    ) -> Option<(LocalIngressWork, Option<DecisionResult>)> {
        if let Some((work, pending)) = self.pending_decision.take() {
            let connected = self
                .local_terminals
                .connection(work.terminal)
                .is_some_and(|signal| *signal.borrow());
            if !may_claim || !connected {
                record_local(
                    report,
                    work.reply,
                    Err(ControllerError::Task(
                        aelia_core::tasks::TransitionError::StaleAttempt,
                    )),
                );
            } else {
                match pending.result.try_recv() {
                    Ok(result) => {
                        if self.decision_fence_is_current(&pending) {
                            let result = if Instant::now() >= pending.deadline {
                                Err(aelia_domain::InferenceFailureKind::Timeout)
                            } else {
                                result.map_err(|error| error.kind)
                            };
                            return Some((work, Some(result)));
                        }
                        record_local(
                            report,
                            work.reply,
                            Err(ControllerError::Task(
                                aelia_core::tasks::TransitionError::StaleAttempt,
                            )),
                        );
                    }
                    Err(TryRecvError::Disconnected) => {
                        return Some((
                            work,
                            Some(Err(aelia_domain::InferenceFailureKind::Unavailable)),
                        ));
                    }
                    Err(TryRecvError::Empty) => self.pending_decision = Some((work, pending)),
                }
            }
        }
        let work = local.try_recv().ok()?.admit(
            &mut self.controller,
            &mut self.local_terminals,
            now,
            may_claim,
            report,
        )?;
        let Some(lane) = &self.decisions else {
            return Some((work, None));
        };
        let Some(disclosure) = work.disclosure.as_ref() else {
            return Some((
                work,
                Some(Err(
                    aelia_domain::InferenceFailureKind::DisclosureNotAllowed,
                )),
            ));
        };
        let Some(connection) = self.local_terminals.connection(work.terminal) else {
            record_local(report, work.reply, Err(ControllerError::InvalidInput));
            return None;
        };
        if !*connection.borrow() {
            record_local(
                report,
                work.reply,
                Err(ControllerError::Task(
                    aelia_core::tasks::TransitionError::StaleAttempt,
                )),
            );
            return None;
        }
        if self.pending_decision.is_some() || self.pending_reassessment.is_some() {
            record_local(
                report,
                work.reply,
                Err(aelia_domain::CommitError::Busy.into()),
            );
            return None;
        }
        match self
            .controller
            .prepare_decision(&work.submission, work.chat_session, now, disclosure)
        {
            Ok(Some(request)) => match lane.submit(request, connection) {
                Ok(pending) => self.pending_decision = Some((work, pending)),
                Err(error) => return Some((work, Some(Err(error)))),
            },
            Ok(None) => return Some((work, None)),
            Err(error) => record_local(report, work.reply, Err(error)),
        }
        None
    }

    fn adopt_local_turn(
        controller: &mut Controller<E>,
        terminals: &LocalTerminals,
        work: &LocalIngressWork,
        now: u64,
        assessment: Option<DecisionResult>,
    ) -> LocalResult {
        let connection = assessment
            .as_ref()
            .is_some_and(Result::is_ok)
            .then(|| terminals.connection(work.terminal))
            .flatten();
        let live = connection.as_ref().map(watch::Receiver::borrow);
        if assessment.as_ref().is_some_and(Result::is_ok)
            && !live.as_ref().is_some_and(|connected| **connected)
        {
            return Err(ControllerError::Task(
                aelia_core::tasks::TransitionError::StaleAttempt,
            ));
        }
        controller.defer_cognition(
            &work.submission,
            work.chat_session,
            work.terminal,
            now,
            assessment,
            work.disclosure.as_ref(),
        )
    }

    pub(super) fn service_cognition(
        &mut self,
        now: u64,
        local: &Receiver<LocalWork>,
        may_claim: bool,
        report: &mut ExitReport,
    ) {
        self.local_terminals.reap(&mut self.controller);
        let Some(lane) = &mut self.cognition else {
            self.service_reassessment(now, may_claim, report);
            if let Some((work, assessment)) = self.next_local_turn(now, local, may_claim, report) {
                let result = Self::adopt_local_turn(
                    &mut self.controller,
                    &self.local_terminals,
                    &work,
                    now,
                    assessment,
                );
                self.local_terminals.complete(
                    &mut self.controller,
                    report,
                    (Some(work.reply), work.terminal),
                    result,
                    now,
                );
            }
            return;
        };
        if lane.active.is_none()
            && lane.late.is_none()
            && let Some((request, outcome, affect_input)) = self.controller.take_engine_work()
        {
            let terminal = self.controller.pending_terminal();
            let connection = self.local_terminals.connection(terminal);
            let live = connection.as_ref().map(watch::Receiver::borrow);
            let (mut active, job) = ActiveCognition::new(
                request,
                affect_input,
                outcome,
                (None, terminal),
                connection.clone(),
                now,
            );
            let dispatched = may_claim
                && (terminal.is_none() || live.as_ref().is_some_and(|connected| **connected))
                && lane.ready
                && self
                    .controller
                    .authorize_engine_dispatch(&job.request, now)
                    .is_ok()
                && lane.jobs.try_send(job).is_ok();
            drop(live);
            if dispatched {
                lane.active = Some(active);
            } else {
                let result = self
                    .controller
                    .finish_cognition(
                        active.attempt,
                        Err(aelia_domain::ProviderError::Disabled),
                        None,
                        now,
                        &mut active.outcome,
                    )
                    .map(|_| active.outcome);
                self.local_terminals.complete(
                    &mut self.controller,
                    report,
                    (active.reply, active.terminal),
                    result,
                    now,
                );
            }
        }
        if let Some(memory) = &mut self.memory_reads {
            memory.service(
                &self.controller,
                lane.active.as_ref().map(|active| active.attempt),
                now,
            );
        }
        if let Some(active) = lane.active.as_ref() {
            let received = lane.results.try_recv();
            if now >= active.deadline && !matches!(received, Err(TryRecvError::Disconnected)) {
                let mut active = lane.active.take().expect("active cognition");
                active.stop_affect();
                let result = self
                    .controller
                    .finish_cognition(
                        active.attempt,
                        Err(aelia_domain::ProviderError::Ambiguous),
                        None,
                        now,
                        &mut active.outcome,
                    )
                    .map(|_| active.outcome);
                self.local_terminals.complete(
                    &mut self.controller,
                    report,
                    (active.reply, active.terminal),
                    result,
                    now,
                );
                match received {
                    Ok(completion) if !completion.available => self.controller.disable_cognition(),
                    Err(TryRecvError::Empty) => lane.late = Some(active.attempt),
                    _ => {}
                }
                return;
            }
            match received {
                Ok(completion) => {
                    let mut active = lane.active.take().expect("active cognition");
                    let current_evidence = self.memory_reads.as_ref().is_none_or(|memory| {
                        memory.published_is_current(&self.controller, active.attempt, now)
                    });
                    let affect = completion.affect.filter(|_| {
                        active.affect_stop.is_some()
                            && (active.terminal.is_none()
                                || self
                                    .local_terminals
                                    .connection(active.terminal)
                                    .is_some_and(|connected| *connected.borrow()))
                    });
                    let result = if current_evidence {
                        self.controller
                            .finish_cognition_with_affect(
                                active.attempt,
                                completion.output,
                                (completion.call_latency_us, affect),
                                now,
                                &mut active.outcome,
                            )
                            .map(|_| active.outcome)
                    } else {
                        self.controller
                            .cancel_cognition(active.attempt.task_id)
                            .and(Err(ControllerError::Task(
                                aelia_core::tasks::TransitionError::StaleAttempt,
                            )))
                    };
                    if !completion.available {
                        self.controller.disable_cognition();
                    }
                    self.local_terminals.complete(
                        &mut self.controller,
                        report,
                        (active.reply, active.terminal),
                        result,
                        now,
                    );
                }
                Err(TryRecvError::Disconnected) => {
                    let mut active = lane.active.take().expect("active cognition");
                    let result = self
                        .controller
                        .finish_cognition(
                            active.attempt,
                            Err(aelia_domain::ProviderError::Ambiguous),
                            None,
                            now,
                            &mut active.outcome,
                        )
                        .map(|_| active.outcome);
                    self.local_terminals.complete(
                        &mut self.controller,
                        report,
                        (active.reply, active.terminal),
                        result,
                        now,
                    );
                    lane.ready = false;
                    self.controller.disable_cognition();
                }
                Err(TryRecvError::Empty) => {}
            }
        }
        if lane.late.is_some() {
            match lane.results.try_recv() {
                Ok(completion) => {
                    lane.late = None;
                    if !completion.available {
                        self.controller.disable_cognition();
                    }
                }
                Err(TryRecvError::Disconnected) => {
                    lane.late = None;
                    lane.ready = false;
                    self.controller.disable_cognition();
                }
                Err(TryRecvError::Empty) => {}
            }
        }
        self.controller
            .set_worker_busy(lane.active.is_some() || lane.late.is_some());
        if self.service_reassessment(now, may_claim, report) {
            return;
        }
        let Some((work, assessment)) = self.next_local_turn(now, local, may_claim, report) else {
            return;
        };
        let lane = self.cognition.as_mut().expect("cognition lane");
        let outcome = Self::adopt_local_turn(
            &mut self.controller,
            &self.local_terminals,
            &work,
            now,
            assessment,
        );
        if let Some((request, outcome, affect_input)) = self.controller.take_engine_work() {
            let (mut active, job) = ActiveCognition::new(
                request,
                affect_input,
                outcome,
                (Some(work.reply), work.terminal),
                self.local_terminals.connection(work.terminal),
                now,
            );
            if lane.ready
                && self
                    .controller
                    .authorize_engine_dispatch(&job.request, now)
                    .is_ok()
                && lane.jobs.try_send(job).is_ok()
            {
                lane.active = Some(active);
            } else {
                let result = self
                    .controller
                    .finish_cognition(
                        active.attempt,
                        Err(aelia_domain::ProviderError::Disabled),
                        None,
                        now,
                        &mut active.outcome,
                    )
                    .map(|_| active.outcome);
                self.local_terminals.complete(
                    &mut self.controller,
                    report,
                    (active.reply, active.terminal),
                    result,
                    now,
                );
            }
        } else {
            self.local_terminals.complete(
                &mut self.controller,
                report,
                (Some(work.reply), work.terminal),
                outcome,
                now,
            );
        }
    }
}
