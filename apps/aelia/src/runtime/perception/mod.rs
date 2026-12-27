mod cognition;
mod control;
mod delivery;
mod discord;
mod ingress;
mod memory;
mod telegram;

use cognition::CognitionLane;
use control::{Control, LocalIngressWork, LocalResult, LocalTerminals, LocalWork, record_local};
pub use control::{ExitReport, GatewayControl, GatewayControlReceiver, TerminalSession};
use delivery::ReplyLane;
use discord::DiscordBotWorker;
pub use discord::DiscordIngress;
pub use ingress::PlatformIngress;
use memory::MemoryLane;
use telegram::TelegramLane;
pub use telegram::{TelegramProgress, TelegramUpdates};

use crate::runtime::cognition::decision::{
    DecisionLane, DecisionResult, DecisionTurnMetadata, LocalTopology, PendingDecision,
};
use crate::runtime::controller::{
    Controller, ControllerError, DeferredText, IngestOutcome, LocalSubmission, execute_engine,
};
use crate::runtime::memory::{CognitionMemory, RecallBackend, RecallSender};
use aelia_core::{
    observability::{CognitionMetrics, RuntimeStatus},
    perception::PerceptionPolicy,
    state::kernel::StateStore,
};
use aelia_domain::EnginePort;
use aelia_domain::{
    CheckpointTransition, ConversationScope, DecisionReason, DeliveryId, IngressError,
    IngressReceipt, LocalPresentationReceipt, LocalTerminal, MessageEvent, PerceptionConfig,
    Platform, PlatformReceipt, ReplayStatus, SecretRef, SourceAccount, SourceCheckpoint,
    SourceEventIdentity, valid_perception_id,
};
use aelia_infra::memory::hindsight::worker::{MemoryCompletion, MemoryDispatch, MemoryWork};
use aelia_infra::platform::telegram::bot::transport::{TelegramTransport, TransportError};
use aelia_infra::platform::{
    discord::bot::protocol::{DiscordProtocol, ProtocolAction},
    discord::bot::runtime::{DiscordRuntime, RuntimeAction as DiscordRuntimeAction},
    discord::bot::transport::{DiscordTransport, DiscordTransportError},
    discord::normalization::{DiscordChannel, DiscordMode, DiscordNormalizer},
    ingress::{AdmissionCorrelation, AdmittedMessage, DiscordAdmission, enqueue_discord_dispatch},
    queue::{AdmissionQueue, AdmissionReceiver, AdmissionSender, EnqueueError},
    telegram::bot::polling::{PendingAction, PollCheckpoint, PollingState, ReplayEvidence},
    telegram::bot::runtime::{AdmissionOutcome, RuntimeError, TelegramDriver},
};
use aelia_infra::storage::{
    DeliveryError, DispatchClaim, LocalDispatchClaim, LocalPresentationDraft,
    LocalRenderCompletion, ParticipationRecord, PlatformSender, SourceRecovery,
};
use serde_json::Value;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
    mpsc::{self, Receiver, SyncSender, TryRecvError, TrySendError},
};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use tokio::sync::{oneshot, watch};

const MAX_PER_LANE: usize = 256;
const MAX_LANE_BYTES: usize = 4 * 1024 * 1024;
const WORK_INTERVAL: Duration = Duration::from_millis(1);
pub const MAX_LOCAL_TERMINALS: usize = 8;

pub struct PerceptionGateway<E: EnginePort> {
    controller: Controller<E>,
    policy: Arc<PerceptionConfig>,
    lanes: Vec<(SourceAccount, AdmissionReceiver<AdmittedMessage>)>,
    next_lane: usize,
    admission_open: Arc<AtomicBool>,
    replies: Vec<(SourceAccount, ReplyLane)>,
    telegram: Vec<TelegramLane>,
    telegram_actor_ids: std::collections::HashSet<i64>,
    discord_bots: Vec<(SourceAccount, DiscordBotWorker)>,
    memory: Vec<MemoryLane>,
    next_memory_lane: usize,
    memory_backends: Vec<RecallBackend>,
    memory_reads: Option<CognitionMemory>,
    cognition: Option<CognitionLane>,
    affect: Option<crate::runtime::cognition::affect::AffectEvaluator>,
    decisions: Option<DecisionLane>,
    pending_decision: Option<(LocalIngressWork, PendingDecision)>,
    pending_reassessment: Option<(DeferredText, PendingDecision)>,
    reply_failures: u64,
    telemetry: Option<aelia_infra::runtime_telemetry::RuntimeTelemetry>,
    timings: Option<mpsc::SyncSender<IngressTiming>>,
    local_terminals: LocalTerminals,
    pending_replies: std::collections::VecDeque<(String, u64)>,
    collecting_replies: bool,
    prefix_open: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct IngressTiming {
    pub platform: Platform,
    pub queue_wait: Duration,
    pub coordinator: Duration,
    pub transaction: aelia_infra::storage::ParticipationTiming,
    pub prefix: usize,
}

impl<E: EnginePort> PerceptionGateway<E> {
    pub fn new(controller: Controller<E>) -> Self {
        let policy = Arc::new(controller.perception_config().clone());
        let ready = controller.admits_observation();
        Self {
            controller,
            policy,
            lanes: Vec::new(),
            next_lane: 0,
            admission_open: Arc::new(AtomicBool::new(ready)),
            replies: Vec::new(),
            telegram: Vec::new(),
            telegram_actor_ids: std::collections::HashSet::new(),
            discord_bots: Vec::new(),
            memory: Vec::new(),
            next_memory_lane: 0,
            memory_backends: Vec::new(),
            memory_reads: None,
            cognition: None,
            affect: None,
            decisions: None,
            pending_decision: None,
            pending_reassessment: None,
            reply_failures: 0,
            telemetry: None,
            timings: None,
            local_terminals: LocalTerminals::default(),
            pending_replies: std::collections::VecDeque::new(),
            collecting_replies: false,
            prefix_open: false,
        }
    }

    pub fn register(
        &mut self,
        account: SourceAccount,
        count: usize,
        bytes: usize,
    ) -> Result<PlatformIngress, IngressError> {
        if !valid_perception_id(&account.account)
            || !self.policy.adapters.iter().any(|adapter| {
                adapter.enabled
                    && adapter.platform == account.platform
                    && adapter.account == account.account
                    && adapter.secret_ref != SecretRef::Unavailable
            })
            || self
                .lanes
                .iter()
                .any(|(registered, _)| registered == &account)
            || count > MAX_PER_LANE
            || bytes > MAX_LANE_BYTES
        {
            return Err(IngressError::Invalid);
        }
        let (sender, receiver) =
            AdmissionQueue::bounded_bytes(count, bytes, AdmittedMessage::queued_bytes)
                .map_err(|_| IngressError::Invalid)?;
        self.lanes.push((account.clone(), receiver));
        Ok(PlatformIngress {
            account,
            policy: Arc::clone(&self.policy),
            sender,
            open: Arc::clone(&self.admission_open),
        })
    }

    pub fn configure_decision(
        &mut self,
        gateway: Arc<aelia_infra::inference::gateway::LlmGateway>,
        timeout: Duration,
    ) -> std::io::Result<()> {
        self.decisions = Some(DecisionLane::start(gateway, timeout)?);
        Ok(())
    }

    pub fn configure_affect(
        &mut self,
        gateway: Arc<aelia_infra::inference::gateway::LlmGateway>,
        model: String,
        timeout: Duration,
    ) -> std::io::Result<()> {
        self.affect = Some(crate::runtime::cognition::affect::AffectEvaluator::new(
            gateway, model, timeout,
        )?);
        Ok(())
    }

    pub fn start<S>(
        self,
        clock: impl Fn() -> u64 + Send + 'static,
        observe: S,
    ) -> Result<(GatewayControl, JoinHandle<ExitReport>), IngressError>
    where
        E: Send + 'static,
        S: FnMut(SourceAccount, Result<IngressReceipt, IngressError>) + Send + 'static,
    {
        let mut gateway = self;
        if !gateway.memory_backends.is_empty() {
            gateway.memory_reads = Some(CognitionMemory::start(std::mem::take(
                &mut gateway.memory_backends,
            ))?);
        }
        if let Some(engine) = gateway.controller.take_engine() {
            let recall = gateway.memory_reads.as_ref().map(CognitionMemory::sender);
            gateway.cognition = Some(CognitionLane::start(engine, recall, gateway.affect.take())?);
        }
        let (control, receiver) = GatewayControl::channel();
        let thread = thread::Builder::new()
            .name("aelia-perception".into())
            .spawn(move || gateway.run(receiver, clock, observe))
            .map_err(|_| IngressError::Unavailable)?;
        Ok((control, thread))
    }

    pub(super) fn set_runtime_telemetry(
        &mut self,
        telemetry: aelia_infra::runtime_telemetry::RuntimeTelemetry,
    ) {
        self.telemetry = Some(telemetry);
    }

    pub fn runtime_telemetry(&self) -> Option<aelia_infra::runtime_telemetry::RuntimeTelemetry> {
        self.telemetry.clone()
    }

    pub fn set_ingress_timings(&mut self, sink: SyncSender<IngressTiming>) {
        self.timings = Some(sink);
    }

    fn measure(
        &self,
        platform: Platform,
        enqueued: Instant,
        started: Instant,
        receipt: Result<IngressReceipt, IngressError>,
    ) {
        if self.prefix_open
            || receipt != Ok(IngressReceipt::AcceptedTransient)
            || (self.timings.is_none() && self.telemetry.is_none())
        {
            return;
        }
        let queue_wait = started.saturating_duration_since(enqueued);
        let coordinator = started.elapsed();
        let transaction = self.controller.store().last_participation_timing();
        if let Some(feed) = &self.telemetry {
            feed.observed_ingress(queue_wait, coordinator, transaction);
        }
        if let (Some(sink), Some(transaction)) = (&self.timings, transaction) {
            let _ = sink.try_send(IngressTiming {
                platform,
                queue_wait,
                coordinator,
                transaction,
                prefix: 1,
            });
        }
    }

    pub fn pause(&mut self) -> Result<(), IngressError> {
        if let Some(active) = self
            .cognition
            .as_mut()
            .and_then(|lane| lane.active.as_mut())
        {
            active.stop_affect();
        }
        self.admission_open.store(false, Ordering::Release);
        self.controller.pause().map_err(Into::into)
    }

    pub fn resume(&mut self) -> Result<(), IngressError> {
        self.controller.resume()?;
        self.admission_open.store(true, Ordering::Release);
        Ok(())
    }

    pub fn tick(&mut self, now_ms: u64) -> crate::runtime::controller::TickOutcome {
        self.collect_receipts(now_ms);
        self.queue_reassessment(now_ms);
        let outcome = self.controller.tick_with_decision_pending(
            now_ms,
            self.pending_decision.is_some() || self.pending_reassessment.is_some(),
        );
        if outcome == crate::runtime::controller::TickOutcome::Responded
            && self.admission_open.load(Ordering::Acquire)
        {
            self.submit_last_reply(now_ms);
        }
        outcome
    }

    pub fn controller(&self) -> &Controller<E> {
        &self.controller
    }

    pub fn into_controller(self) -> Controller<E> {
        self.admission_open.store(false, Ordering::Release);
        self.controller
    }

    fn runtime_status(&self, report: &ExitReport, now_ms: u64) -> RuntimeStatus {
        let store = self.controller.store();
        let canonical = store.canonical_metrics().ok();
        let storage = store.check_storage_admission();
        let admission =
            self.admission_open.load(Ordering::Acquire) && canonical.is_some() && storage.is_ok();
        let lifecycle = self.controller.lifecycle_state();
        let snapshot = RuntimeStatus {
            lifecycle: match lifecycle {
                aelia_core::lifecycle::LifecycleState::Ready
                    if canonical.is_none()
                        || storage == Err(aelia_domain::CommitError::Unavailable) =>
                {
                    aelia_core::lifecycle::LifecycleState::Degraded
                }
                other => other,
            },
            local_admission: admission && self.controller.admits_observation(),
            reasoning_admission: admission && self.controller.admits_reasoning(),
            canonical,
            storage: store.storage_metrics().ok().flatten(),
            engine_usage: store.engine_usage_metrics().ok(),
            memory: store.memory_diagnostics(now_ms).ok(),
            cognition: self
                .controller
                .current_state()
                .ok()
                .map(|state| CognitionMetrics {
                    valence: state.affect.valence,
                    arousal: state.affect.arousal,
                    focus_salience: state
                        .attention
                        .focus_topic
                        .as_deref()
                        .map(|topic| state.attention.salience_of(topic)),
                    tracked_topics: state.attention.salience.len()
                        + state
                            .conversation_attention
                            .iter()
                            .map(|entry| entry.attention.salience.len())
                            .sum::<usize>(),
                    scheduler: state.scheduler,
                }),
            last_decision: store.last_decision_metrics().ok().flatten(),
            goal_review_due: store
                .next_goal_review(now_ms)
                .ok()
                .map(|goal| goal.is_some()),
            queued_platform_bytes: self.lanes.iter().map(|(_, lane)| lane.queued_bytes()).sum(),
            platform_terminal: report.completed,
            platform_refused: report.refused,
            local_accepted: report.local_completed,
            local_refused: report.local_refused,
            replies_inflight: self.replies.iter().filter(|(_, lane)| lane.busy).count(),
            reply_failures: self.reply_failures,
            engine_inflight: self
                .cognition
                .as_ref()
                .is_some_and(|lane| lane.active.is_some() || lane.late.is_some()),
            engine_active_task: self
                .cognition
                .as_ref()
                .and_then(|lane| lane.active.as_ref())
                .map(|active| active.attempt.task_id),
            memory_inflight: self.memory.iter().any(|lane| lane.busy),
            memory_settled: report.memory_settled,
            memory_errors: report.memory_errors,
        };
        if let Some(feed) = &self.telemetry {
            feed.observed_status(&snapshot);
        }
        snapshot
    }

    pub fn run(
        mut self,
        control: GatewayControlReceiver,
        clock: impl Fn() -> u64,
        mut observe: impl FnMut(SourceAccount, Result<IngressReceipt, IngressError>),
    ) -> ExitReport {
        let mut report = ExitReport::default();
        let mut drain_until = None;
        let mut next_tick = 0;
        self.collecting_replies = true;
        loop {
            if let Some(deadline) = drain_until
                && Instant::now() >= deadline
            {
                break;
            }
            if drain_until.is_none() {
                match control.0.try_recv() {
                    Ok(Control::Pause(reply)) => {
                        let _ = reply.send(self.pause());
                    }
                    Ok(Control::Resume(reply)) => {
                        let _ = reply.send(self.resume());
                    }
                    Ok(Control::CancelTask(task, reply)) => {
                        if let Some(active) = self
                            .cognition
                            .as_mut()
                            .and_then(|lane| lane.active.as_mut())
                            .filter(|active| active.attempt.task_id == task)
                        {
                            active.stop_affect();
                        }
                        let result = self.controller.cancel_cognition(task);
                        if result.is_ok()
                            && let Some(lane) = &mut self.cognition
                            && lane
                                .active
                                .as_ref()
                                .is_some_and(|active| active.attempt.task_id == task)
                            && let Some(active) = lane.active.take()
                        {
                            lane.late = Some(active.attempt);
                            self.local_terminals.complete(
                                &mut self.controller,
                                &mut report,
                                (active.reply, active.terminal),
                                Err(ControllerError::Task(
                                    aelia_core::tasks::TransitionError::StaleAttempt,
                                )),
                                clock(),
                            );
                        }
                        let _ = reply.send(result);
                    }
                    Ok(Control::Revoke(scope, reply)) => {
                        let _ = reply.send(self.revoke_reply(&scope));
                    }
                    Ok(Control::Drain(deadline)) => {
                        if let Some(active) = self
                            .cognition
                            .as_mut()
                            .and_then(|lane| lane.active.as_mut())
                        {
                            active.stop_affect();
                        }
                        self.admission_open.store(false, Ordering::Release);
                        report.reply_failures = self.pending_replies.len() as u64;
                        self.pending_replies.clear();
                        drain_until = Some(deadline);
                    }
                    Err(TryRecvError::Disconnected) => break,
                    Err(TryRecvError::Empty) => {
                        if let Ok(reply) = control.2.try_recv() {
                            let _ = reply.send(self.runtime_status(&report, clock()));
                        }
                    }
                }
            }
            let now = clock();
            self.service_cognition(
                now,
                &control.1,
                drain_until.is_none() && self.admission_open.load(Ordering::Acquire),
                &mut report,
            );
            self.service_memory(
                now,
                drain_until.is_none() && self.admission_open.load(Ordering::Acquire),
                &mut report,
            );
            let polled = drain_until.is_none()
                && self.service_telegram(now / 1_000, &mut observe, &mut report);
            let ingress = if drain_until.is_some() {
                self.collect_receipts(now);
                None
            } else {
                self.dispatch_next(now)
            };
            if let Some((account, result)) = ingress {
                report.completed += u64::from(result.is_ok());
                report.refused += u64::from(result.is_err());
                observe(account, result);
            } else if drain_until.is_some()
                && !self.has_inflight_replies()
                && self.controller.store().local_render_inflight() == Ok(false)
                && self
                    .cognition
                    .as_ref()
                    .is_none_or(|lane| lane.active.is_none() && lane.late.is_none())
                && self.memory.iter().all(|lane| !lane.busy || !lane.ready)
            {
                break;
            } else if !polled {
                thread::sleep(WORK_INTERVAL);
            }
            if drain_until.is_none() && now >= next_tick {
                self.controller.set_worker_busy(
                    self.cognition
                        .as_ref()
                        .is_some_and(|lane| lane.active.is_some() || lane.late.is_some()),
                );
                self.tick(now);
                if let Some((terminal, outcome)) = self.controller.take_presentable_tick_turn() {
                    self.local_terminals.complete(
                        &mut self.controller,
                        &mut report,
                        (None, Some(terminal)),
                        Ok(outcome),
                        now,
                    );
                }
                next_tick = now.saturating_add(1_000);
            }
            if drain_until.is_none()
                && self.admission_open.load(Ordering::Acquire)
                && let Some((id, admitted)) = self.pending_replies.pop_front()
            {
                self.submit_reply_by_id(&id, clock().max(admitted));
            }
        }
        self.admission_open.store(false, Ordering::Release);
        let stopped_at = clock();
        while let Ok(work) = control.1.try_recv() {
            work.admit(
                &mut self.controller,
                &mut self.local_terminals,
                stopped_at,
                false,
                &mut report,
            );
        }
        report.local_presentation_errors += u64::from(
            self.controller
                .close_local_presentations(stopped_at)
                .is_err(),
        );
        report.discarded_unacknowledged = self
            .lanes
            .iter()
            .map(|(_, receiver)| {
                let mut count = 0;
                while receiver.try_recv().is_ok() {
                    count += 1;
                }
                count
            })
            .sum();
        report.inflight_replies = self.replies.iter().filter(|(_, lane)| lane.busy).count();
        report.reply_failures += self.reply_failures + self.pending_replies.len() as u64;
        report.telegram_gap_signals = self.telegram.iter().map(|lane| lane.recovery_gaps).sum();
        report.telegram_polls_inflight = self.telegram.iter().filter(|lane| lane.polling).count();
        report.discord_gap_signals = self
            .discord_bots
            .iter_mut()
            .map(|(_, worker)| worker.shutdown())
            .sum();
        report.memory_inflight = self.memory.iter().any(|lane| lane.busy);
        if let Some(lane) = &mut self.cognition {
            report.engine_inflight = lane.active.is_some() || lane.late.is_some();
            if let Some(active) = lane.active.take() {
                let _ = self.controller.cancel_cognition(active.attempt.task_id);
                self.local_terminals.complete(
                    &mut self.controller,
                    &mut report,
                    (active.reply, active.terminal),
                    Err(ControllerError::Task(
                        aelia_core::tasks::TransitionError::StaleAttempt,
                    )),
                    stopped_at,
                );
            }
        }
        self.controller.stop();
        report
    }
}
