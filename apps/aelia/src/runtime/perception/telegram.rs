use super::*;

pub trait TelegramUpdates {
    fn verify_polling(&mut self) -> Result<(), TransportError>;
    fn authenticated_actor(&mut self) -> Result<Option<i64>, TransportError> {
        Ok(None)
    }
    fn get_updates(
        &mut self,
        offset: Option<i64>,
        timeout_seconds: u8,
    ) -> Result<Vec<Value>, TransportError>;
}

impl TelegramUpdates for TelegramTransport {
    fn authenticated_actor(&mut self) -> Result<Option<i64>, TransportError> {
        self.bot_id().map(Some)
    }
    fn verify_polling(&mut self) -> Result<(), TransportError> {
        TelegramTransport::verify_polling(self)
    }
    fn get_updates(
        &mut self,
        offset: Option<i64>,
        timeout_seconds: u8,
    ) -> Result<Vec<Value>, TransportError> {
        TelegramTransport::get_updates(self, offset, timeout_seconds)
    }
}

enum PollResponse {
    Ready(Option<i64>),
    PreflightFailed,
    Fetched(Result<Vec<Value>, TransportError>),
}

pub(super) struct TelegramLane {
    input: PlatformIngress,
    pub(super) driver: TelegramDriver,
    requests: SyncSender<Option<i64>>,
    responses: Receiver<PollResponse>,
    _worker: JoinHandle<()>,
    ready: bool,
    pub(super) polling: bool,
    pub(super) stopped: bool,
    retry_at: Instant,
    pub(super) recovery_gaps: u64,
}

impl TelegramLane {
    fn start<T: TelegramUpdates + Send + 'static>(
        input: PlatformIngress,
        driver: TelegramDriver,
        recovery: SourceRecovery,
        mut transport: T,
        seconds: u8,
    ) -> Result<Self, IngressError> {
        let (requests, poll) = mpsc::sync_channel(1);
        let (complete, responses) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("aelia-telegram-poll".into())
            .spawn(move || {
                let actor = transport
                    .authenticated_actor()
                    .and_then(|actor| transport.verify_polling().map(|_| actor));
                let Ok(actor) = actor else {
                    let _ = complete.send(PollResponse::PreflightFailed);
                    return;
                };
                if complete.send(PollResponse::Ready(actor)).is_err() {
                    return;
                }
                while let Ok(offset) = poll.recv() {
                    if complete
                        .send(PollResponse::Fetched(
                            transport.get_updates(offset, seconds),
                        ))
                        .is_err()
                    {
                        break;
                    }
                }
            })
            .map_err(|_| IngressError::Unavailable)?;
        Ok(Self {
            input,
            driver,
            requests,
            responses,
            _worker: worker,
            ready: false,
            polling: false,
            stopped: false,
            retry_at: Instant::now(),
            recovery_gaps: u64::from(recovery.possible_gap),
        })
    }

    pub(super) fn fail(&mut self, report: &mut ExitReport) {
        self.stopped = true;
        report.transport_errors += 1;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TelegramProgress {
    Terminal(IngressReceipt),
    ReplayUncertain,
    BatchComplete,
}

fn millis(seconds: u64) -> Result<u64, IngressError> {
    seconds.checked_mul(1_000).ok_or(IngressError::Invalid)
}

impl<E: EnginePort> PerceptionGateway<E> {
    pub fn start_with_telegram<T>(
        mut self,
        inputs: Vec<(PlatformIngress, T)>,
        poll_seconds: u8,
        clock: impl Fn() -> u64 + Send + 'static,
        observe: impl FnMut(SourceAccount, Result<IngressReceipt, IngressError>) + Send + 'static,
    ) -> Result<(GatewayControl, JoinHandle<ExitReport>), IngressError>
    where
        E: Send + 'static,
        T: TelegramUpdates + Send + 'static,
    {
        if poll_seconds > 50 {
            return Err(IngressError::Invalid);
        }
        for (input, _) in &inputs {
            if !Arc::ptr_eq(&input.open, &self.admission_open)
                || input.account.platform != Platform::TelegramBot
                || inputs
                    .iter()
                    .filter(|(other, _)| other.account == input.account)
                    .count()
                    != 1
            {
                return Err(IngressError::Invalid);
            }
        }
        for (input, transport) in inputs {
            let (driver, recovery) = self.restore_telegram(&input, clock() / 1_000)?;
            self.telegram.push(TelegramLane::start(
                input,
                driver,
                recovery,
                transport,
                poll_seconds,
            )?);
        }
        self.start(clock, observe)
    }
    pub fn restore_telegram(
        &self,
        input: &PlatformIngress,
        now_seconds: u64,
    ) -> Result<(TelegramDriver, SourceRecovery), IngressError> {
        if !Arc::ptr_eq(&input.open, &self.admission_open) {
            return Err(IngressError::Invalid);
        }
        let recovery = self
            .controller
            .store()
            .source_recovery(&input.account, millis(now_seconds)?)
            .map_err(IngressError::from)?;
        let checkpoint = recovery
            .checkpoint
            .as_ref()
            .map(|checkpoint| PollCheckpoint {
                account: checkpoint.account.account.clone(),
                epoch: checkpoint.epoch,
                next_offset: Some(checkpoint.cursor),
                last_observed_at: (checkpoint.last_observed_at_ms != 0)
                    .then_some(checkpoint.last_observed_at_ms / 1_000),
            });
        let state = PollingState::restore(checkpoint, &input.account.account, now_seconds)
            .map_err(|_| IngressError::Invalid)?;
        Ok((TelegramDriver::new(state), recovery))
    }

    pub fn advance_telegram(
        &mut self,
        input: &PlatformIngress,
        driver: &mut TelegramDriver,
        now_seconds: u64,
    ) -> Result<TelegramProgress, IngressError> {
        if input.account.platform != Platform::TelegramBot
            || input.account.account != driver.account()
            || !Arc::ptr_eq(&input.open, &self.admission_open)
        {
            return Err(IngressError::Invalid);
        }
        let now_ms = millis(now_seconds)?;
        if !self.prefix_open {
            self.collect_receipts(now_ms);
        }
        if !self.controller.admits_observation() || !self.admission_open.load(Ordering::Acquire) {
            return Err(IngressError::Retryable);
        }
        let account = &input.account;
        let expected = self
            .controller
            .store()
            .source_checkpoint(account)
            .map_err(IngressError::from)?;
        let policy_revision = self.policy.revision();
        let transition =
            |candidate: &PollCheckpoint| -> Result<CheckpointTransition, IngressError> {
                let cursor = candidate.next_offset.ok_or(IngressError::Invalid)?;
                let observed = candidate.last_observed_at.ok_or(IngressError::Invalid)?;
                Ok(CheckpointTransition {
                    expected: expected.clone(),
                    next: SourceCheckpoint {
                        account: account.clone(),
                        epoch: candidate.epoch,
                        cursor,
                        last_observed_at_ms: millis(observed)?,
                        policy_revision,
                    },
                })
            };
        match driver.action() {
            PendingAction::Done => Ok(TelegramProgress::BatchComplete),
            PendingAction::Reconcile(id) => {
                match self
                    .controller
                    .store()
                    .reconcile_source(account, id, now_ms)
                    .map_err(IngressError::from)?
                {
                    ReplayStatus::Uncertain => Ok(TelegramProgress::ReplayUncertain),
                    ReplayStatus::New => {
                        driver
                            .reconcile(ReplayEvidence::New, |_| Err(()))
                            .map_err(|_| IngressError::Invalid)?;
                        self.advance_telegram(input, driver, now_seconds)
                    }
                    ReplayStatus::AlreadyTerminal => {
                        driver.commit_replayed(|candidate| {
                            let checkpoint = transition(candidate)?;
                            self.controller
                                .checkpoint_terminal(Some(&checkpoint), IngressReceipt::Duplicate)
                                .map(|_| ())
                        })?;
                        Ok(TelegramProgress::Terminal(IngressReceipt::Duplicate))
                    }
                }
            }
            PendingAction::Process(id) => {
                let started = Instant::now();
                let policy = PerceptionPolicy::new(&self.policy);
                let admission = driver
                    .admit(&policy, now_ms, &input.sender)
                    .map_err(|_| IngressError::Invalid)?;
                match admission {
                    AdmissionOutcome::Ignored => {
                        driver.commit_ignored(id, |candidate| {
                            let checkpoint = transition(candidate)?;
                            self.controller
                                .checkpoint_terminal(
                                    Some(&checkpoint),
                                    IngressReceipt::IgnoredByPolicy,
                                )
                                .map(|_| ())
                        })?;
                        Ok(TelegramProgress::Terminal(IngressReceipt::IgnoredByPolicy))
                    }
                    AdmissionOutcome::Queued | AdmissionOutcome::AwaitingCompletion => {
                        let receiver = &self
                            .lanes
                            .iter()
                            .find(|(key, _)| key == account)
                            .ok_or(IngressError::Invalid)?
                            .1;
                        let mut message =
                            receiver.try_recv().map_err(|_| IngressError::Unavailable)?;
                        let correlation =
                            message.correlation.take().ok_or(IngressError::Invalid)?;
                        if !matches!(correlation, AdmissionCorrelation::TelegramAttempt { update_id, .. } if update_id == id)
                        {
                            return Err(IngressError::Invalid);
                        }
                        let enqueued = message.enqueued_at;
                        let receipt = driver.commit_attempt(&correlation, |candidate| {
                            let checkpoint = transition(candidate)?;
                            message.event.source_identity = SourceEventIdentity::Stable(format!(
                                "telegram:{}:{id}",
                                candidate.epoch
                            ));
                            self.controller
                                .ingest_checkpointed(message.event, now_ms, &checkpoint)
                        })?;
                        self.measure(account.platform, enqueued, started, Ok(receipt));
                        if receipt == IngressReceipt::AcceptedTransient {
                            self.submit_last_reply(now_ms);
                        }
                        Ok(TelegramProgress::Terminal(receipt))
                    }
                    AdmissionOutcome::Retry => Err(IngressError::Retryable),
                    AdmissionOutcome::Disconnected => Err(IngressError::Unavailable),
                }
            }
            PendingAction::Retry(_) => Err(IngressError::Retryable),
        }
    }
    fn advance_telegram_prefix(
        &mut self,
        input: &PlatformIngress,
        driver: &mut TelegramDriver,
        now_seconds: u64,
    ) -> Result<Vec<IngressReceipt>, IngressError> {
        let size = driver.pending_count().min(6);
        let started = Instant::now();
        let snapshot = self.controller.begin_ingress_prefix()?;
        let began = Instant::now();
        self.prefix_open = true;
        let saved = driver.clone();
        let reply_len = self.pending_replies.len();
        let mut terminal = Vec::with_capacity(size);
        let result = (|| {
            for _ in 0..size {
                match self.advance_telegram(input, driver, now_seconds)? {
                    TelegramProgress::Terminal(receipt) => terminal.push(receipt),
                    _ => return Err(IngressError::Invalid),
                }
            }
            Ok(())
        })();
        self.prefix_open = false;
        if let Err(error) = result {
            *driver = saved;
            self.pending_replies.truncate(reply_len);
            self.controller.finish_ingress_prefix(snapshot, false)?;
            return Err(error);
        }
        let before_commit = Instant::now();
        if let Err(error) = self.controller.finish_ingress_prefix(snapshot, true) {
            *driver = saved;
            self.pending_replies.truncate(reply_len);
            return Err(error);
        }
        if self.timings.is_some() || self.telemetry.is_some() {
            let finished = Instant::now();
            let coordinator = finished.duration_since(started);
            let transaction = aelia_infra::storage::ParticipationTiming {
                writer_wait: began.duration_since(started),
                transaction: before_commit.duration_since(began),
                commit: finished.duration_since(before_commit),
            };
            if let Some(feed) = &self.telemetry {
                feed.observed_telegram_prefix(coordinator, transaction);
            }
            if let Some(sink) = &self.timings {
                let _ = sink.try_send(IngressTiming {
                    platform: Platform::TelegramBot,
                    queue_wait: Duration::ZERO,
                    coordinator,
                    transaction,
                    prefix: terminal.len(),
                });
            }
        }
        Ok(terminal)
    }

    pub(super) fn service_telegram(
        &mut self,
        now_seconds: u64,
        observe: &mut impl FnMut(SourceAccount, Result<IngressReceipt, IngressError>),
        report: &mut ExitReport,
    ) -> bool {
        let mut progressed = false;
        let mut lanes = std::mem::take(&mut self.telegram);
        for lane in &mut lanes {
            if lane.stopped {
                continue;
            }
            match lane.responses.try_recv() {
                Ok(response) => match response {
                    PollResponse::Ready(actor) => {
                        if actor.is_some_and(|actor| self.telegram_actor_ids.contains(&actor)) {
                            lane.fail(report);
                        } else {
                            if let Some(actor) = actor {
                                self.telegram_actor_ids.insert(actor);
                            }
                            lane.driver.set_own_actor_id(actor);
                            lane.ready = true;
                        }
                    }
                    PollResponse::PreflightFailed => lane.fail(report),
                    PollResponse::Fetched(updates) => {
                        lane.polling = false;
                        match updates {
                            Ok(updates) => {
                                let empty = updates.is_empty();
                                if let Err(error) =
                                    lane.driver.receive_updates(updates, now_seconds)
                                {
                                    lane.recovery_gaps += 1;
                                    if !matches!(error, RuntimeError::Poll(aelia_infra::platform::telegram::bot::polling::PollError::ClockMovedBackwards | aelia_infra::platform::telegram::bot::polling::PollError::EpochBoundaryCrossed)) {
                                        let _ = lane.driver.cancel_poll();
                                        lane.fail(report);
                                    }
                                } else if empty {
                                    lane.retry_at = Instant::now() + Duration::from_millis(100);
                                }
                            }
                            Err(
                                TransportError::PollerConflict | TransportError::WebhookConfigured,
                            ) => lane.fail(report),
                            Err(error) => {
                                let _ = lane.driver.cancel_poll();
                                report.transport_errors += 1;
                                let wait = match error {
                                    TransportError::RateLimited {
                                        retry_after_seconds,
                                    } => retry_after_seconds.unwrap_or(1),
                                    _ => 1,
                                };
                                lane.retry_at = Instant::now()
                                    .checked_add(Duration::from_secs(wait.max(1)))
                                    .unwrap_or_else(|| {
                                        Instant::now() + Duration::from_secs(24 * 60 * 60)
                                    });
                            }
                        }
                    }
                },
                Err(TryRecvError::Disconnected) => {
                    lane.polling = false;
                    lane.fail(report);
                }
                Err(TryRecvError::Empty) => {}
            }
            if !lane.ready
                || lane.stopped
                || lane.polling
                || Instant::now() < lane.retry_at
                || !self.admission_open.load(Ordering::Acquire)
            {
                continue;
            }
            if lane.driver.action() == PendingAction::Done {
                match lane.driver.begin_poll(now_seconds) {
                    Ok(offset) if lane.requests.try_send(offset).is_ok() => {
                        lane.polling = true;
                        progressed = true;
                    }
                    _ => lane.fail(report),
                }
            } else if lane.driver.pending_count() >= 4
                && matches!(lane.driver.action(), PendingAction::Process(_))
            {
                let account = lane.input.account.clone();
                match self.advance_telegram_prefix(&lane.input, &mut lane.driver, now_seconds) {
                    Ok(receipts) => {
                        progressed = true;
                        report.completed += receipts.len() as u64;
                        for receipt in receipts {
                            observe(account.clone(), Ok(receipt));
                        }
                    }
                    Err(IngressError::Retryable) => {
                        report.refused += 1;
                        lane.retry_at = Instant::now() + Duration::from_millis(20);
                    }
                    Err(error) => {
                        lane.fail(report);
                        observe(account, Err(error));
                    }
                }
            } else {
                let account = lane.input.account.clone();
                match self.advance_telegram(&lane.input, &mut lane.driver, now_seconds) {
                    Ok(TelegramProgress::Terminal(receipt)) => {
                        progressed = true;
                        report.completed += 1;
                        observe(account, Ok(receipt));
                    }
                    Ok(TelegramProgress::ReplayUncertain) => {
                        lane.recovery_gaps += 1;
                        lane.fail(report);
                        observe(account, Err(IngressError::Unavailable));
                    }
                    Ok(TelegramProgress::BatchComplete) => {}
                    Err(IngressError::Retryable) => {
                        report.refused += 1;
                        lane.retry_at = Instant::now() + Duration::from_millis(20);
                    }
                    Err(error) => {
                        lane.fail(report);
                        observe(account, Err(error));
                    }
                }
            }
        }
        self.telegram = lanes;
        progressed
    }
}
