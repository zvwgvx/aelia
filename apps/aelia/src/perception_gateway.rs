use crate::cognition_memory::{CognitionMemory, RecallSender};
use crate::cognitive_decision::{
    DecisionLane, DecisionResult, DecisionTurnMetadata, LocalTopology, PendingDecision,
};
use crate::controller::{
    Controller, ControllerError, DeferredText, IngestOutcome, LocalSubmission, execute_engine,
};
use aelia_core::{
    observability::{CognitionMetrics, RuntimeStatus},
    perception::PerceptionPolicy,
    state_kernel::StateStore,
};
use aelia_domain::EnginePort;
use aelia_domain::{
    CheckpointTransition, ConversationScope, DecisionReason, DeliveryId, IngressError,
    IngressReceipt, LocalPresentationReceipt, LocalTerminal, MessageEvent, PerceptionConfig,
    Platform, PlatformReceipt, ReplayStatus, SecretRef, SourceAccount, SourceCheckpoint,
    SourceEventIdentity, valid_perception_id,
};
use aelia_infra::platform::telegram_transport::{TelegramTransport, TransportError};
use aelia_infra::platform::{
    discord::{DiscordChannel, DiscordMode, DiscordNormalizer},
    discord_protocol::{DiscordProtocol, ProtocolAction},
    discord_runtime::{DiscordRuntime, RuntimeAction as DiscordRuntimeAction},
    discord_transport::{DiscordTransport, DiscordTransportError},
    ingress::{AdmissionCorrelation, AdmittedMessage, DiscordAdmission, enqueue_discord_dispatch},
    queue::{AdmissionQueue, AdmissionReceiver, AdmissionSender, EnqueueError},
    telegram::{PendingAction, PollCheckpoint, PollingState, ReplayEvidence},
    telegram_runtime::{AdmissionOutcome, RuntimeError, TelegramDriver},
};
use aelia_infra::provider::hindsight_worker::{MemoryCompletion, MemoryDispatch, MemoryWork};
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
    memory: Option<MemoryLane>,
    memory_reads: Option<CognitionMemory>,
    cognition: Option<CognitionLane>,
    affect: Option<crate::affect::AffectEvaluator>,
    decisions: Option<DecisionLane>,
    pending_decision: Option<(LocalIngressWork, PendingDecision)>,
    pending_reassessment: Option<(DeferredText, PendingDecision)>,
    reply_failures: u64,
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

#[derive(Clone)]
pub struct PlatformIngress {
    account: SourceAccount,
    policy: Arc<PerceptionConfig>,
    sender: AdmissionSender<AdmittedMessage>,
    open: Arc<AtomicBool>,
}

impl PlatformIngress {
    pub fn account(&self) -> &SourceAccount {
        &self.account
    }

    pub fn queue(&self, event: MessageEvent) -> Result<(), IngressError> {
        if !self.open.load(Ordering::Acquire) {
            return Err(IngressError::Retryable);
        }
        if self.account != (&event.scope).into() || self.account.platform == Platform::TelegramBot {
            return Err(IngressError::Invalid);
        }
        self.sender
            .try_send(AdmittedMessage {
                permission: aelia_core::perception::IngressDecision::ObserveOnly,
                event,
                correlation: None,
                enqueued_at: Instant::now(),
            })
            .map_err(|error| match error {
                EnqueueError::Full(_) => IngressError::Retryable,
                EnqueueError::Disconnected(_) => IngressError::Unavailable,
            })
    }

    pub fn discord(&self, authenticated_actor: &str) -> Result<DiscordIngress, IngressError> {
        let mode = match self.account.platform {
            Platform::DiscordBot => DiscordMode::Bot,
            Platform::DiscordSelfbot => DiscordMode::Selfbot,
            _ => return Err(IngressError::Invalid),
        };
        let normalizer = DiscordNormalizer::new(mode, &self.account.account, authenticated_actor)
            .map_err(|_| IngressError::Invalid)?;
        Ok(DiscordIngress {
            input: self.clone(),
            normalizer,
            protocol: DiscordProtocol::new(),
            pending: None,
            possible_gap: false,
        })
    }
}

pub struct DiscordIngress {
    input: PlatformIngress,
    normalizer: DiscordNormalizer,
    protocol: DiscordProtocol,
    pending: Option<(String, Value)>,
    possible_gap: bool,
}

impl DiscordIngress {
    pub fn receive(&mut self, frame: &Value, now_ms: u64) -> Result<ProtocolAction, IngressError> {
        let action = self
            .protocol
            .receive(frame, now_ms)
            .map_err(|_| IngressError::Invalid)?;
        if matches!(action, ProtocolAction::Reconnect) {
            self.pending = None;
            if frame.get("op").and_then(Value::as_u64) == Some(9)
                && frame.get("d").and_then(Value::as_bool) == Some(false)
            {
                self.possible_gap = true;
            }
        }
        if let ProtocolAction::Dispatch { name, data, .. } = &action {
            if matches!(
                name.as_str(),
                "MESSAGE_CREATE" | "MESSAGE_UPDATE" | "MESSAGE_DELETE"
            ) {
                self.pending = Some((name.clone(), data.clone()));
            } else {
                self.protocol
                    .accept_dispatch()
                    .map_err(|_| IngressError::Invalid)?;
            }
        }
        Ok(action)
    }

    pub fn admit(
        &mut self,
        channel: DiscordChannel,
        observed_at_ms: u64,
    ) -> Result<DiscordAdmission, IngressError> {
        if !self.input.open.load(Ordering::Acquire) {
            return Ok(DiscordAdmission::Retry);
        }
        let (name, data) = self.pending.as_ref().ok_or(IngressError::Invalid)?;
        let policy = PerceptionPolicy::new(&self.input.policy);
        let disposition = enqueue_discord_dispatch(
            &policy,
            &self.normalizer,
            name,
            data,
            channel,
            observed_at_ms,
            &self.input.sender,
        )
        .map_err(|_| IngressError::Invalid)?;
        if matches!(
            disposition,
            DiscordAdmission::Queued | DiscordAdmission::Ignored
        ) {
            self.protocol
                .accept_dispatch()
                .map_err(|_| IngressError::Invalid)?;
            self.pending = None;
        }
        Ok(disposition)
    }

    pub fn heartbeat_due(&mut self, now_ms: u64) -> Result<Option<ProtocolAction>, IngressError> {
        let action = self
            .protocol
            .heartbeat_due(now_ms)
            .map_err(|_| IngressError::Invalid)?;
        if matches!(action, Some(ProtocolAction::Reconnect)) {
            self.disconnected();
        }
        Ok(action)
    }

    pub fn disconnected(&mut self) {
        self.protocol.disconnected();
        self.pending = None;
    }

    pub fn possible_gap(&self) -> bool {
        self.possible_gap
    }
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
            memory: None,
            memory_reads: None,
            cognition: None,
            affect: None,
            decisions: None,
            pending_decision: None,
            pending_reassessment: None,
            reply_failures: 0,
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
        gateway: Arc<aelia_infra::provider::llm_gateway::LlmGateway>,
        timeout: Duration,
    ) -> std::io::Result<()> {
        self.decisions = Some(DecisionLane::start(gateway, timeout)?);
        Ok(())
    }

    pub fn configure_affect(
        &mut self,
        gateway: Arc<aelia_infra::provider::llm_gateway::LlmGateway>,
        model: String,
        timeout: Duration,
    ) -> std::io::Result<()> {
        self.affect = Some(crate::affect::AffectEvaluator::new(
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

    pub fn register_discord_bot_loopback(
        &mut self,
        input: &PlatformIngress,
        endpoint: &str,
        authenticated_actor: &str,
        token: &str,
    ) -> Result<(), IngressError> {
        let endpoint = endpoint.to_owned();
        self.register_discord_bot_worker(input, authenticated_actor, token, 0, move || {
            DiscordTransport::connect_loopback(&endpoint)
        })
    }

    fn register_discord_bot_worker(
        &mut self,
        input: &PlatformIngress,
        authenticated_actor: &str,
        token: &str,
        intents: u64,
        connect: impl Fn() -> Result<DiscordTransport, DiscordTransportError> + Send + 'static,
    ) -> Result<(), IngressError> {
        if input.account.platform != Platform::DiscordBot
            || !Arc::ptr_eq(&input.open, &self.admission_open)
            || self
                .discord_bots
                .iter()
                .any(|(account, _)| account == &input.account)
        {
            return Err(IngressError::Invalid);
        }
        let normalizer = DiscordNormalizer::new(
            DiscordMode::Bot,
            &input.account.account,
            authenticated_actor,
        )
        .map_err(|_| IngressError::Invalid)?;
        let worker = DiscordBotWorker::start(
            input.clone(),
            normalizer,
            token.to_owned(),
            intents,
            connect,
            |_| None,
        )?;
        self.discord_bots.push((input.account.clone(), worker));
        Ok(())
    }

    pub fn register_local_memory_reads(
        &mut self,
        binding: aelia_domain::MemoryBinding,
        budget: aelia_domain::MemoryReadBudget,
        backend: impl aelia_core::ports::memory::MemoryKernel + Send + 'static,
    ) -> Result<(), IngressError> {
        if self.memory_reads.is_some() || !budget.is_valid() {
            return Err(IngressError::Invalid);
        }
        self.controller
            .store()
            .validate_provider_binding(&binding)?;
        if binding.conversation.is_some() {
            return Err(IngressError::Invalid);
        }
        let lane = CognitionMemory::start(binding.clone(), budget, backend)?;
        self.controller.attach_memory_read_binding(binding)?;
        self.memory_reads = Some(lane);
        Ok(())
    }

    pub fn register_memory_worker<W: MemoryDispatch + Send + 'static>(
        &mut self,
        binding: aelia_domain::MemoryBinding,
        worker: W,
    ) -> Result<(), IngressError> {
        if self.memory.is_some() {
            return Err(IngressError::Invalid);
        }
        self.controller
            .store()
            .validate_provider_binding(&binding)
            .map_err(IngressError::from)?;
        let (work, jobs) = mpsc::sync_channel(1);
        let (completions, receipts) = mpsc::sync_channel(1);
        let thread = thread::Builder::new()
            .name("aelia-memory-outbox".into())
            .spawn(move || {
                while let Ok(job) = jobs.recv() {
                    if completions.send(worker.dispatch_job(job)).is_err() {
                        break;
                    }
                }
            })
            .map_err(|_| IngressError::Unavailable)?;
        self.memory = Some(MemoryLane {
            binding,
            work,
            receipts,
            _thread: thread,
            pending: None,
            busy: false,
            ready: true,
            next_claim: Instant::now(),
            next_settlement: Instant::now(),
        });
        Ok(())
    }

    pub fn register_reply_worker<S: PlatformSender + Send + 'static>(
        &mut self,
        input: &PlatformIngress,
        mut sender: S,
    ) -> Result<(), IngressError> {
        if !Arc::ptr_eq(&input.open, &self.admission_open)
            || self
                .replies
                .iter()
                .any(|(account, _)| account == &input.account)
            || !self.policy.adapters.iter().any(|adapter| {
                adapter.platform == input.account.platform
                    && adapter.account == input.account.account
                    && adapter
                        .allowed_scopes
                        .iter()
                        .any(|scope| scope.observe && scope.reply)
            })
        {
            return Err(IngressError::Invalid);
        }
        let (work, jobs) = mpsc::sync_channel::<ReplyWork>(1);
        let (completion, receipts) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("aelia-platform-reply".into())
            .spawn(move || {
                while let Ok(job) = jobs.recv() {
                    let receipt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        sender.send(&job.claim, job.text)
                    }))
                    .unwrap_or(PlatformReceipt::Uncertain);
                    let receipt = match receipt {
                        PlatformReceipt::Acknowledged { ref external_id }
                            if !valid_perception_id(external_id) =>
                        {
                            PlatformReceipt::Uncertain
                        }
                        receipt => receipt,
                    };
                    if completion.send((job.claim, receipt)).is_err() {
                        break;
                    }
                }
            })
            .map_err(|_| IngressError::Unavailable)?;
        self.replies.push((
            input.account.clone(),
            ReplyLane {
                work,
                receipts,
                _worker: worker,
                busy: false,
                pending_receipt: None,
            },
        ));
        Ok(())
    }

    pub fn collect_receipts(&mut self, now_ms: u64) {
        for (_, lane) in &mut self.replies {
            let receipt = lane
                .pending_receipt
                .take()
                .or_else(|| lane.receipts.try_recv().ok());
            if let Some((claim, receipt)) = receipt {
                match self
                    .controller
                    .settle_delivery(&claim, receipt.clone(), now_ms)
                {
                    Ok(()) => lane.busy = false,
                    Err(_) => {
                        lane.pending_receipt = Some((claim, receipt));
                        if !self.controller.admits_observation() {
                            self.admission_open.store(false, Ordering::Release);
                        }
                    }
                }
            }
        }
    }

    pub fn has_inflight_replies(&self) -> bool {
        self.replies.iter().any(|(_, lane)| lane.busy)
    }

    pub fn reply_failures(&self) -> u64 {
        self.reply_failures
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
        if !self.prefix_open
            && receipt == Ok(IngressReceipt::AcceptedTransient)
            && let Some(sink) = &self.timings
            && let Some(transaction) = self.controller.store().last_participation_timing()
        {
            let _ = sink.try_send(IngressTiming {
                platform,
                queue_wait: started.saturating_duration_since(enqueued),
                coordinator: started.elapsed(),
                transaction,
                prefix: 1,
            });
        }
    }

    fn submit_last_reply(&mut self, now_ms: u64) {
        let Some(decision) = self
            .controller
            .last_decision()
            .filter(|decision| decision.reason == DecisionReason::LocalGreeting)
        else {
            return;
        };
        if self.replies.is_empty() {
            return;
        }
        if self.collecting_replies {
            if self.pending_replies.len() >= 32 {
                self.reply_failures += 1;
            } else {
                self.pending_replies
                    .push_back((decision.decision_id.clone(), now_ms));
            }
            return;
        }
        let id = decision.decision_id.clone();
        self.submit_reply_by_id(&id, now_ms);
    }

    fn submit_reply_by_id(&mut self, id: &str, now_ms: u64) {
        let record = match self.controller.store().participation(id) {
            Ok(Some(record)) if record.message.is_some() => record,
            Ok(_) => return,
            Err(_) => {
                self.reply_failures += 1;
                return;
            }
        };
        self.submit_reply(record, now_ms);
    }

    fn submit_reply(&mut self, record: ParticipationRecord, now_ms: u64) {
        let Some(message) = &record.message else {
            return;
        };
        let account = SourceAccount::from(&message.scope);
        let Some((_, lane)) = self.replies.iter_mut().find(|(key, _)| key == &account) else {
            return;
        };
        if lane.busy {
            self.reply_failures += 1;
            return;
        }
        let (claim, text) = match self.controller.claim_greeting(&record, now_ms) {
            Ok(work) => work,
            Err(DeliveryError::NotPending) => return,
            Err(_) => {
                self.reply_failures += 1;
                return;
            }
        };
        match lane.work.try_send(ReplyWork { claim, text }) {
            Ok(()) => lane.busy = true,
            Err(TrySendError::Full(job) | TrySendError::Disconnected(job)) => {
                self.reply_failures += 1;
                lane.pending_receipt = Some((job.claim, PlatformReceipt::DefinitiveFailure));
                lane.busy = true;
            }
        }
    }

    pub fn dispatch_next(
        &mut self,
        now_ms: u64,
    ) -> Option<(SourceAccount, Result<IngressReceipt, IngressError>)> {
        self.collect_receipts(now_ms);
        if !self.controller.admits_observation() {
            return None;
        }
        for _ in 0..self.lanes.len() {
            let (account, receiver) = &self.lanes[self.next_lane];
            self.next_lane = (self.next_lane + 1) % self.lanes.len();
            if account.platform == Platform::TelegramBot {
                continue;
            }
            if let Ok(message) = receiver.try_recv() {
                let account = account.clone();
                let started = Instant::now();
                let receipt = self.controller.ingest_at(message.event, now_ms);
                self.measure(account.platform, message.enqueued_at, started, receipt);
                if receipt == Ok(IngressReceipt::AcceptedTransient)
                    && self.admission_open.load(Ordering::Acquire)
                {
                    self.submit_last_reply(now_ms);
                }
                if !self.controller.admits_observation() {
                    self.admission_open.store(false, Ordering::Release);
                }
                return Some((account, receipt));
            }
        }
        None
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

    pub fn revoke_reply(&mut self, scope: &ConversationScope) -> Result<usize, DeliveryError> {
        let result = self.controller.revoke_reply(scope);
        if !self.controller.admits_observation() {
            self.admission_open.store(false, Ordering::Release);
        }
        result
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

    pub fn tick(&mut self, now_ms: u64) -> crate::controller::TickOutcome {
        self.collect_receipts(now_ms);
        self.queue_reassessment(now_ms);
        let outcome = self.controller.tick_with_decision_pending(
            now_ms,
            self.pending_decision.is_some() || self.pending_reassessment.is_some(),
        );
        if outcome == crate::controller::TickOutcome::Responded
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
        if let Some(sink) = &self.timings {
            let _ = sink.try_send(IngressTiming {
                platform: Platform::TelegramBot,
                queue_wait: Duration::ZERO,
                coordinator: started.elapsed(),
                transaction: aelia_infra::storage::ParticipationTiming {
                    writer_wait: began.duration_since(started),
                    transaction: before_commit.duration_since(began),
                    commit: before_commit.elapsed(),
                },
                prefix: terminal.len(),
            });
        }
        Ok(terminal)
    }

    fn service_telegram(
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
                                    if !matches!(error, RuntimeError::Poll(aelia_infra::platform::telegram::PollError::ClockMovedBackwards | aelia_infra::platform::telegram::PollError::EpochBoundaryCrossed)) {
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

    fn queue_reassessment(&mut self, now: u64) {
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

    fn service_reassessment(&mut self, now: u64, may_claim: bool, report: &mut ExitReport) -> bool {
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

    fn service_cognition(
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

    fn service_memory(&mut self, now: u64, may_claim: bool, report: &mut ExitReport) {
        let Some(lane) = &mut self.memory else {
            return;
        };
        if lane.pending.is_none() && lane.busy && lane.ready {
            match lane.receipts.try_recv() {
                Ok(completion) => lane.pending = Some(completion),
                Err(TryRecvError::Disconnected) => {
                    lane.ready = false;
                    report.memory_errors += 1;
                }
                Err(TryRecvError::Empty) => {}
            }
        }
        if let Some(completion) = lane.pending.as_ref()
            && Instant::now() >= lane.next_settlement
        {
            match self.controller.settle_memory_work(completion, now) {
                Ok(()) => {
                    lane.pending = None;
                    lane.busy = false;
                    report.memory_settled += 1;
                }
                Err(aelia_domain::CommitError::Busy) => {
                    lane.next_settlement = Instant::now() + Duration::from_millis(20);
                }
                Err(aelia_domain::CommitError::RevisionConflict { .. }) => {
                    lane.pending = None;
                    lane.busy = false;
                    lane.ready = false;
                    report.memory_errors += 1;
                }
                Err(_) => {
                    lane.pending = None;
                    lane.ready = false;
                    report.memory_errors += 1;
                }
            }
        }
        if !may_claim || lane.busy || !lane.ready || Instant::now() < lane.next_claim {
            return;
        }
        lane.next_claim = Instant::now() + Duration::from_millis(50);
        match self.controller.claim_memory_work(&lane.binding, now) {
            Ok(Some(work)) => {
                lane.busy = true;
                if lane.work.try_send(work).is_err() {
                    lane.ready = false;
                    report.memory_errors += 1;
                }
            }
            Ok(None) | Err(aelia_domain::CommitError::Busy) => {}
            Err(_) => {
                lane.ready = false;
                report.memory_errors += 1;
            }
        }
    }

    fn runtime_status(&self, report: &ExitReport, now_ms: u64) -> RuntimeStatus {
        let store = self.controller.store();
        let canonical = store.canonical_metrics().ok();
        let storage = store.check_storage_admission();
        let admission =
            self.admission_open.load(Ordering::Acquire) && canonical.is_some() && storage.is_ok();
        let lifecycle = self.controller.lifecycle_state();
        RuntimeStatus {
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
                    tracked_topics: state.attention.salience.len(),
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
            memory_inflight: self.memory.as_ref().is_some_and(|lane| lane.busy),
            memory_settled: report.memory_settled,
            memory_errors: report.memory_errors,
        }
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
                && self
                    .memory
                    .as_ref()
                    .is_none_or(|lane| !lane.busy || !lane.ready)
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
        report.memory_inflight = self.memory.as_ref().is_some_and(|lane| lane.busy);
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

struct ActiveCognition {
    attempt: aelia_domain::AttemptRef,
    deadline: u64,
    outcome: IngestOutcome,
    reply: Option<SyncSender<LocalResult>>,
    terminal: Option<LocalTerminal>,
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

    fn stop_affect(&mut self) {
        drop(self.affect_stop.take());
    }
}

struct CognitionLane {
    jobs: SyncSender<EngineWork>,
    results: Receiver<EngineCompletion>,
    active: Option<ActiveCognition>,
    late: Option<aelia_domain::AttemptRef>,
    _worker: JoinHandle<()>,
    ready: bool,
}

impl CognitionLane {
    fn start<E: EnginePort + Send + 'static>(
        mut engine: E,
        recall: Option<RecallSender>,
        evaluator: Option<crate::affect::AffectEvaluator>,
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
                            && crate::controller::affect_eligible(text) =>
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

struct DiscordBotWorker {
    stop: Arc<AtomicBool>,
    gaps: Arc<std::sync::atomic::AtomicU64>,
    thread: Option<JoinHandle<()>>,
}

impl DiscordBotWorker {
    fn start(
        input: PlatformIngress,
        normalizer: DiscordNormalizer,
        token: String,
        intents: u64,
        connect: impl Fn() -> Result<DiscordTransport, DiscordTransportError> + Send + 'static,
        resolve: impl Fn(&str) -> Option<DiscordChannel> + Send + 'static,
    ) -> Result<Self, IngressError> {
        let stop = Arc::new(AtomicBool::new(false));
        let gaps = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let exit = Arc::clone(&stop);
        let gap_count = Arc::clone(&gaps);
        let thread = thread::Builder::new()
            .name("aelia-discord-bot".into())
            .spawn(move || {
                let start = Instant::now();
                let base = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|time| time.as_millis() as u64)
                    .unwrap_or(0);
                let clock = || base.saturating_add(start.elapsed().as_millis() as u64);
                let Ok(transport) = connect() else {
                    gap_count.fetch_add(1, Ordering::Relaxed);
                    return;
                };
                let Ok(mut runtime) = DiscordRuntime::new(transport, &token, intents) else {
                    gap_count.fetch_add(1, Ordering::Relaxed);
                    return;
                };
                let mut pending: Option<(String, Value, DiscordChannel, u64)> = None;
                let policy = PerceptionPolicy::new(&input.policy);
                while !exit.load(Ordering::Acquire) {
                    let action = if let Some((name, data, channel, observed)) = pending.as_ref() {
                        let receipt = if input.open.load(Ordering::Acquire) {
                            enqueue_discord_dispatch(
                                &policy,
                                &normalizer,
                                name,
                                data,
                                channel.clone(),
                                *observed,
                                &input.sender,
                            )
                            .unwrap_or(DiscordAdmission::Disconnected)
                        } else {
                            DiscordAdmission::Retry
                        };
                        match receipt {
                            DiscordAdmission::Queued | DiscordAdmission::Ignored => {
                                if runtime.accept_dispatch().is_err() {
                                    break;
                                }
                                pending = None;
                                continue;
                            }
                            DiscordAdmission::Retry => runtime.poll_while_pending(clock()),
                            DiscordAdmission::Disconnected => break,
                        }
                    } else {
                        runtime.step(clock())
                    };
                    match action {
                        Ok(DiscordRuntimeAction::Progress) => {}
                        Ok(DiscordRuntimeAction::Dispatch { name, data }) => {
                            if let Some(channel) =
                                discord_worker_channel(&input, &name, &data, &resolve)
                            {
                                pending = Some((name, data, channel, clock()));
                            } else if runtime.accept_dispatch().is_err() {
                                break;
                            }
                        }
                        Ok(DiscordRuntimeAction::Reconnect) | Err(_) => {
                            pending = None;
                            gap_count.fetch_add(1, Ordering::Relaxed);
                            let mut reconnected = false;
                            for attempt in 0..4u64 {
                                let until =
                                    Instant::now() + Duration::from_millis(250u64 << attempt);
                                while Instant::now() < until && !exit.load(Ordering::Acquire) {
                                    thread::sleep(Duration::from_millis(16));
                                }
                                if exit.load(Ordering::Acquire) {
                                    break;
                                }
                                if let Ok(transport) = connect()
                                    && runtime.replace_transport(transport).is_ok()
                                {
                                    reconnected = true;
                                    break;
                                }
                            }
                            if !reconnected {
                                break;
                            }
                        }
                    }
                }
            })
            .map_err(|_| IngressError::Unavailable)?;
        Ok(Self {
            stop,
            gaps,
            thread: Some(thread),
        })
    }

    fn shutdown(&mut self) -> u64 {
        self.stop.store(true, Ordering::Release);
        if self.thread.as_ref().is_some_and(JoinHandle::is_finished)
            && let Some(thread) = self.thread.take()
        {
            let _ = thread.join();
        }
        self.gaps.load(Ordering::Relaxed)
    }
}

impl Drop for DiscordBotWorker {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn discord_worker_channel(
    input: &PlatformIngress,
    name: &str,
    data: &Value,
    resolve: &impl Fn(&str) -> Option<DiscordChannel>,
) -> Option<DiscordChannel> {
    if !matches!(name, "MESSAGE_CREATE" | "MESSAGE_UPDATE" | "MESSAGE_DELETE") {
        return None;
    }
    let channel = data.get("channel_id")?.as_str()?;
    let adapter = input.policy.adapters.iter().find(|adapter| {
        adapter.platform == input.account.platform && adapter.account == input.account.account
    })?;
    let rule = adapter.allowed_scopes.iter().find(|rule| {
        rule.observe && rule.thread.as_deref().unwrap_or(&rule.conversation) == channel
    })?;
    let guild = data.get("guild_id").and_then(Value::as_str);
    if rule.kind == aelia_domain::ConversationKind::Direct
        && guild.is_none()
        && rule.thread.is_none()
    {
        return Some(DiscordChannel::DirectMessage {
            channel_id: channel.into(),
        });
    }
    resolve(channel)
}

struct MemoryLane {
    binding: aelia_domain::MemoryBinding,
    work: SyncSender<MemoryWork>,
    receipts: Receiver<MemoryCompletion>,
    _thread: JoinHandle<()>,
    pending: Option<MemoryCompletion>,
    busy: bool,
    ready: bool,
    next_claim: Instant,
    next_settlement: Instant,
}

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

struct TelegramLane {
    input: PlatformIngress,
    driver: TelegramDriver,
    requests: SyncSender<Option<i64>>,
    responses: Receiver<PollResponse>,
    _worker: JoinHandle<()>,
    ready: bool,
    polling: bool,
    stopped: bool,
    retry_at: Instant,
    recovery_gaps: u64,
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

    fn fail(&mut self, report: &mut ExitReport) {
        self.stopped = true;
        report.transport_errors += 1;
    }
}

struct ReplyWork {
    claim: DispatchClaim,
    text: &'static str,
}
struct ReplyLane {
    work: SyncSender<ReplyWork>,
    receipts: Receiver<(DispatchClaim, PlatformReceipt)>,
    _worker: JoinHandle<()>,
    busy: bool,
    pending_receipt: Option<(DispatchClaim, PlatformReceipt)>,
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

#[derive(Clone)]
pub struct GatewayControl(
    SyncSender<Control>,
    SyncSender<LocalWork>,
    SyncSender<SyncSender<RuntimeStatus>>,
);
pub struct GatewayControlReceiver(
    Receiver<Control>,
    Receiver<LocalWork>,
    Receiver<SyncSender<RuntimeStatus>>,
);

type LocalResult = Result<IngestOutcome, ControllerError>;

fn record_local(report: &mut ExitReport, reply: SyncSender<LocalResult>, result: LocalResult) {
    if result.is_ok() {
        report.local_completed = report.local_completed.saturating_add(1);
    } else {
        report.local_refused = report.local_refused.saturating_add(1);
    }
    let _ = reply.send(result);
}

pub struct TerminalSession {
    pub terminal: LocalTerminal,
    pub updates: Receiver<LocalResult>,
    connected: watch::Sender<bool>,
}

impl Drop for TerminalSession {
    fn drop(&mut self) {
        self.connected.send_replace(false);
    }
}

#[derive(Default)]
struct LocalTerminals {
    next: u64,
    entries: Vec<(
        LocalTerminal,
        watch::Receiver<bool>,
        SyncSender<LocalResult>,
    )>,
}

impl LocalTerminals {
    fn connection(&self, terminal: Option<LocalTerminal>) -> Option<watch::Receiver<bool>> {
        let terminal = terminal?;
        self.entries
            .iter()
            .find(|(id, _, _)| *id == terminal)
            .map(|(_, connected, _)| connected.clone())
    }

    fn reap(&mut self, controller: &mut Controller<impl EnginePort>) {
        self.entries.retain(|(id, connected, _)| {
            let connected = *connected.borrow();
            if !connected {
                controller.disconnect_terminal(*id);
            }
            connected
        });
    }

    fn attach(
        &mut self,
        controller: &Controller<impl EnginePort>,
    ) -> Result<TerminalSession, ControllerError> {
        if self.entries.len() >= MAX_LOCAL_TERMINALS {
            return Err(ControllerError::Paused);
        }
        let sequence = controller.store().head()?.sequence;
        self.next = self
            .next
            .max(sequence)
            .checked_add(1)
            .ok_or(aelia_domain::CommitError::Unavailable)?;
        let terminal = LocalTerminal(self.next);
        let (connected, connection) = watch::channel(true);
        let (sender, updates) = mpsc::sync_channel(8);
        self.entries.push((terminal, connection, sender));
        Ok(TerminalSession {
            terminal,
            updates,
            connected,
        })
    }

    fn complete(
        &self,
        controller: &mut Controller<impl EnginePort>,
        report: &mut ExitReport,
        (reply, terminal): (Option<SyncSender<LocalResult>>, Option<LocalTerminal>),
        result: LocalResult,
        now: u64,
    ) {
        let sender = if let Some(reply) = reply.as_ref() {
            if result.is_ok() {
                report.local_completed = report.local_completed.saturating_add(1);
            } else {
                report.local_refused = report.local_refused.saturating_add(1);
            }
            Some(reply)
        } else {
            self.entries
                .iter()
                .find(|(id, connected, _)| Some(*id) == terminal && *connected.borrow())
                .map(|(_, _, sender)| sender)
        };
        let unsent = match sender {
            Some(sender) => match sender.try_send(result) {
                Ok(()) => return,
                Err(TrySendError::Full(result) | TrySendError::Disconnected(result)) => result,
            },
            None => result,
        };
        if let (Some(terminal), Ok(outcome)) = (terminal, unsent)
            && let Some(intent) = outcome.presentation
        {
            report.local_updates_unrendered = report.local_updates_unrendered.saturating_add(1);
            report.local_presentation_errors += u64::from(
                controller
                    .abandon_local_presentation(intent.delivery_id, terminal, now)
                    .is_err(),
            );
        }
    }
}

struct LocalIngressWork {
    submission: LocalSubmission,
    chat_session: Option<u64>,
    terminal: Option<LocalTerminal>,
    disclosure: Option<DecisionTurnMetadata>,
    reply: SyncSender<LocalResult>,
}

type ClaimReply = SyncSender<Result<LocalDispatchClaim, ControllerError>>;
type RenderReply = SyncSender<Result<Option<LocalPresentationReceipt>, ControllerError>>;

enum LocalWork {
    AttachTerminal(SyncSender<Result<TerminalSession, ControllerError>>),
    AbandonPresentation(DeliveryId, LocalTerminal),
    Ingress(LocalIngressWork),
    GoalReview(String, SyncSender<Result<(), ControllerError>>),
    ClaimPresentation(DeliveryId, LocalTerminal, String, ClaimReply),
    Rendered(LocalRenderCompletion, Option<u64>, RenderReply),
}

impl LocalWork {
    fn admit<E: EnginePort>(
        self,
        controller: &mut Controller<E>,
        terminals: &mut LocalTerminals,
        now: u64,
        may_claim: bool,
        report: &mut ExitReport,
    ) -> Option<LocalIngressWork> {
        match self {
            Self::AttachTerminal(reply) => {
                let result = if may_claim {
                    terminals.attach(controller)
                } else {
                    Err(ControllerError::Paused)
                };
                let _ = reply.send(result);
                None
            }
            Self::AbandonPresentation(id, terminal) => {
                report.local_presentation_errors += u64::from(
                    controller
                        .abandon_local_presentation(id, terminal, now)
                        .is_err(),
                );
                None
            }
            Self::Ingress(work) if may_claim => Some(work),
            Self::Ingress(work) => {
                record_local(report, work.reply, Err(ControllerError::Paused));
                None
            }
            Self::GoalReview(goal, reply) => {
                let result = if may_claim {
                    controller.propose_local_goal_review(&goal, now)
                } else {
                    Err(ControllerError::Paused)
                };
                let _ = reply.send(result);
                None
            }
            Self::ClaimPresentation(id, terminal, text, reply) => {
                let result = if may_claim {
                    controller.claim_local_presentation(id, terminal, text, now)
                } else {
                    Err(ControllerError::Paused)
                };
                if matches!(
                    result,
                    Err(ControllerError::Paused
                        | ControllerError::Store(_)
                        | ControllerError::Task(_))
                ) {
                    report.local_presentation_errors += u64::from(
                        controller
                            .abandon_local_presentation(id, terminal, now)
                            .is_err(),
                    );
                }
                let _ = reply.send(result);
                None
            }
            Self::Rendered(completion, session, reply) => {
                let result = controller.record_local_render(completion, session, now);
                report.local_presentation_errors += u64::from(!matches!(result, Ok(Some(_))));
                let _ = reply.send(result);
                None
            }
        }
    }
}

enum Control {
    Pause(SyncSender<Result<(), IngressError>>),
    CancelTask(
        aelia_domain::TaskId,
        SyncSender<Result<aelia_domain::TaskState, ControllerError>>,
    ),
    Resume(SyncSender<Result<(), IngressError>>),
    Revoke(ConversationScope, SyncSender<Result<usize, DeliveryError>>),
    Drain(Instant),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ExitReport {
    pub completed: u64,
    pub refused: u64,
    pub local_completed: u64,
    pub local_refused: u64,
    pub local_updates_unrendered: u64,
    pub local_presentation_errors: u64,
    pub discarded_unacknowledged: usize,
    pub inflight_replies: usize,
    pub reply_failures: u64,
    pub transport_errors: u64,
    pub telegram_gap_signals: u64,
    pub telegram_polls_inflight: usize,
    pub discord_gap_signals: u64,
    pub memory_settled: u64,
    pub memory_errors: u64,
    pub memory_inflight: bool,
    pub engine_inflight: bool,
}

impl GatewayControl {
    pub fn channel() -> (Self, GatewayControlReceiver) {
        let (sender, receiver) = mpsc::sync_channel(1);
        let (ordinary, local) = mpsc::sync_channel(8);
        let (diagnostics, status) = mpsc::sync_channel(1);
        (
            Self(sender, ordinary, diagnostics),
            GatewayControlReceiver(receiver, local, status),
        )
    }

    pub fn status(&self) -> Result<Receiver<RuntimeStatus>, IngressError> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.2.try_send(reply).map_err(|error| match error {
            TrySendError::Full(_) => IngressError::Retryable,
            TrySendError::Disconnected(_) => IngressError::Unavailable,
        })?;
        Ok(receiver)
    }

    pub fn submit_local(
        &self,
        submission: LocalSubmission,
    ) -> Result<Receiver<LocalResult>, IngressError> {
        self.submit_local_in_session(submission, None, None, None)
    }

    pub fn submit_chat(
        &self,
        session: u64,
        submission: LocalSubmission,
    ) -> Result<Receiver<LocalResult>, IngressError> {
        self.submit_local_in_session(submission, Some(session), None, None)
    }

    pub fn submit_terminal(
        &self,
        terminal: LocalTerminal,
        chat: bool,
        submission: LocalSubmission,
    ) -> Result<Receiver<LocalResult>, IngressError> {
        self.submit_local_in_session(submission, chat.then_some(terminal.0), Some(terminal), None)
    }

    pub fn submit_nonconfidential_terminal(
        &self,
        terminal: LocalTerminal,
        submission: LocalSubmission,
    ) -> Result<Receiver<LocalResult>, IngressError> {
        self.submit_nonconfidential_turn(terminal, submission, LocalTopology::default(), None)
    }

    pub fn submit_nonconfidential_turn(
        &self,
        terminal: LocalTerminal,
        submission: LocalSubmission,
        topology: LocalTopology,
        line: Option<u64>,
    ) -> Result<Receiver<LocalResult>, IngressError> {
        if topology
            .reply_to
            .is_some_and(|prior| prior == 0 || line.is_none_or(|line| prior >= line))
        {
            return Err(IngressError::Invalid);
        }
        self.submit_local_in_session(
            submission,
            Some(terminal.0),
            Some(terminal),
            Some(DecisionTurnMetadata { topology, line }),
        )
    }

    fn submit_local_in_session(
        &self,
        submission: LocalSubmission,
        chat_session: Option<u64>,
        terminal: Option<LocalTerminal>,
        disclosure: Option<DecisionTurnMetadata>,
    ) -> Result<Receiver<LocalResult>, IngressError> {
        if submission.text.len() > LocalSubmission::MAX_TEXT_BYTES
            || submission.speaker.len() > 128
            || submission.request_id.len() > 128
            || submission
                .addressed
                .as_ref()
                .is_some_and(|address| address.len() > 128)
        {
            return Err(IngressError::Invalid);
        }
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send_local(LocalWork::Ingress(LocalIngressWork {
            submission,
            chat_session,
            terminal,
            disclosure,
            reply,
        }))?;
        Ok(receiver)
    }

    pub fn attach_terminal(
        &self,
    ) -> Result<Receiver<Result<TerminalSession, ControllerError>>, IngressError> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send_local(LocalWork::AttachTerminal(reply))?;
        Ok(receiver)
    }

    pub fn abandon_presentation(
        &self,
        id: DeliveryId,
        terminal: LocalTerminal,
    ) -> Result<(), IngressError> {
        self.send_local(LocalWork::AbandonPresentation(id, terminal))
    }

    pub fn claim_presentation(
        &self,
        id: DeliveryId,
        terminal: LocalTerminal,
        text: String,
    ) -> Result<Receiver<Result<LocalDispatchClaim, ControllerError>>, IngressError> {
        if text.len() > LocalPresentationDraft::MAX_TEXT_BYTES {
            return Err(IngressError::Invalid);
        }
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send_local(LocalWork::ClaimPresentation(id, terminal, text, reply))?;
        Ok(receiver)
    }

    pub fn record_presentation(
        &self,
        completion: LocalRenderCompletion,
        chat_session: Option<u64>,
    ) -> Result<Receiver<Result<Option<LocalPresentationReceipt>, ControllerError>>, IngressError>
    {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send_local(LocalWork::Rendered(completion, chat_session, reply))?;
        Ok(receiver)
    }

    pub fn propose_local_goal_review(
        &self,
        goal: &str,
    ) -> Result<Receiver<Result<(), ControllerError>>, IngressError> {
        if !(1..=128).contains(&goal.len())
            || !goal
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(IngressError::Invalid);
        }
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send_local(LocalWork::GoalReview(goal.to_owned(), reply))?;
        Ok(receiver)
    }

    fn send_local(&self, work: LocalWork) -> Result<(), IngressError> {
        self.1.try_send(work).map_err(|error| match error {
            TrySendError::Full(_) => IngressError::Retryable,
            TrySendError::Disconnected(_) => IngressError::Unavailable,
        })
    }

    pub fn cancel_task(
        &self,
        task: aelia_domain::TaskId,
    ) -> Result<Receiver<Result<aelia_domain::TaskState, ControllerError>>, IngressError> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send(Control::CancelTask(task, reply))?;
        Ok(receiver)
    }

    pub fn pause(&self) -> Result<Receiver<Result<(), IngressError>>, IngressError> {
        self.request(Control::Pause)
    }
    pub fn resume(&self) -> Result<Receiver<Result<(), IngressError>>, IngressError> {
        self.request(Control::Resume)
    }
    pub fn revoke_reply(
        &self,
        scope: ConversationScope,
    ) -> Result<Receiver<Result<usize, DeliveryError>>, IngressError> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send(Control::Revoke(scope, reply))?;
        Ok(receiver)
    }

    pub fn drain(&self, deadline: Instant) -> Result<(), IngressError> {
        self.send(Control::Drain(deadline))
    }

    fn request(
        &self,
        build: impl FnOnce(SyncSender<Result<(), IngressError>>) -> Control,
    ) -> Result<Receiver<Result<(), IngressError>>, IngressError> {
        let (reply, receiver) = mpsc::sync_channel(1);
        self.send(build(reply))?;
        Ok(receiver)
    }

    fn send(&self, request: Control) -> Result<(), IngressError> {
        self.0.try_send(request).map_err(|error| match error {
            TrySendError::Full(_) => IngressError::Retryable,
            TrySendError::Disconnected(_) => IngressError::Unavailable,
        })
    }
}
