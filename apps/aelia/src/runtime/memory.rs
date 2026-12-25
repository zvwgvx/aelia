use crate::runtime::controller::Controller;
use aelia_core::{memory::investigation::InvestigationError, ports::memory::MemoryKernel};
use aelia_domain::{
    AttemptRef, CapabilitySink, ENGINE_MEMORY_MAX_CALLS, ENGINE_MEMORY_MAX_QUERY_BYTES,
    ENGINE_MEMORY_MAX_RESULT_BYTES, EngineCapabilityRequest, EngineMemoryEvidence,
    EngineMemoryOutcome, EngineMemoryRequest, EnginePort, EngineRequest, IngressError,
    MemoryBinding, MemoryReadBudget, Provenance, ProviderError, RecalledEvidence,
    valid_perception_id,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TryRecvError};
use std::thread;
use std::time::{Duration, Instant};

pub(crate) struct AttemptMemoryBudget {
    remaining: MemoryReadBudget,
    calls: Vec<String>,
    published: Vec<Provenance>,
}

impl AttemptMemoryBudget {
    pub(crate) fn new(remaining: MemoryReadBudget) -> Self {
        Self {
            remaining,
            calls: Vec::new(),
            published: Vec::new(),
        }
    }

    pub(crate) fn published(&self) -> &[Provenance] {
        &self.published
    }

    pub(crate) fn reserve(
        &mut self,
        request: &EngineMemoryRequest,
    ) -> Result<MemoryReadBudget, EngineMemoryOutcome> {
        if !valid_perception_id(&request.call_id)
            || self.calls.contains(&request.call_id)
            || request.query.trim().is_empty()
            || request.query.len() > ENGINE_MEMORY_MAX_QUERY_BYTES
        {
            return Err(EngineMemoryOutcome::Denied);
        }
        let budget = MemoryReadBudget {
            max_bytes: self.remaining.max_bytes.min(ENGINE_MEMORY_MAX_RESULT_BYTES),
            max_recall_tokens: self
                .remaining
                .max_recall_tokens
                .min(MemoryReadBudget::RECALL.max_recall_tokens),
            ..self.remaining
        };
        if !budget.is_valid() || self.calls.len() >= ENGINE_MEMORY_MAX_CALLS {
            return Err(EngineMemoryOutcome::BudgetExhausted);
        }
        self.calls.push(request.call_id.clone());
        self.remaining.max_recall_tokens -= budget.max_recall_tokens;
        Ok(budget)
    }

    pub(crate) fn accept(&mut self, evidence: Vec<EngineMemoryEvidence>) -> EngineMemoryOutcome {
        if evidence.is_empty() {
            return EngineMemoryOutcome::Empty;
        }
        self.remaining.max_items -= evidence.len();
        self.remaining.max_bytes -= evidence
            .iter()
            .map(EngineMemoryEvidence::evidence_bytes)
            .sum::<usize>();
        self.published
            .extend(evidence.iter().map(|item| item.provenance.clone()));
        EngineMemoryOutcome::Evidence(evidence)
    }
}

pub(crate) fn memory_error(error: InvestigationError) -> EngineMemoryOutcome {
    match error {
        InvestigationError::Deadline => EngineMemoryOutcome::Deadline,
        InvestigationError::Provider(ProviderError::StaleAttempt) => {
            EngineMemoryOutcome::StaleAttempt
        }
        InvestigationError::Provider(
            ProviderError::InvalidRequest | ProviderError::ScopeDenied,
        ) => EngineMemoryOutcome::Denied,
        InvestigationError::Provider(_) => EngineMemoryOutcome::Unavailable,
    }
}

pub(crate) struct RecallRequest {
    request: EngineMemoryRequest,
    session_id: String,
    expires: Instant,
    reply: SyncSender<EngineMemoryOutcome>,
}

pub(crate) type RecallSender = SyncSender<RecallRequest>;

pub(crate) struct RecallSink<'a> {
    pub(crate) request: &'a EngineRequest,
    pub(crate) requests: Option<&'a RecallSender>,
}

impl CapabilitySink for RecallSink<'_> {
    fn rejected(&mut self, _: EngineCapabilityRequest) {}

    fn investigate(
        &mut self,
        request: EngineMemoryRequest,
        remaining: Duration,
    ) -> EngineMemoryOutcome {
        if request.attempt != self.request.attempt || request.session_id != self.request.session_id
        {
            return EngineMemoryOutcome::StaleAttempt;
        }
        let Some(requests) = self.requests else {
            return EngineMemoryOutcome::Denied;
        };
        let Some(expires) = Instant::now().checked_add(remaining.min(Duration::from_secs(25)))
        else {
            return EngineMemoryOutcome::Deadline;
        };
        if Instant::now() >= expires {
            return EngineMemoryOutcome::Deadline;
        }
        let (reply, result) = mpsc::sync_channel(1);
        if requests
            .try_send(RecallRequest {
                session_id: self.request.session_id.clone(),
                request,
                expires,
                reply,
            })
            .is_err()
        {
            return EngineMemoryOutcome::Unavailable;
        }
        match result.recv_timeout(expires.saturating_duration_since(Instant::now())) {
            Ok(outcome) => outcome,
            Err(mpsc::RecvTimeoutError::Timeout) => EngineMemoryOutcome::Deadline,
            Err(mpsc::RecvTimeoutError::Disconnected) => EngineMemoryOutcome::Unavailable,
        }
    }
}

struct RecallWork {
    backend: usize,
    query: String,
    budget: MemoryReadBudget,
    expires: Instant,
    cancelled: std::sync::Arc<AtomicBool>,
}

struct PendingRecall {
    attempt: AttemptRef,
    reply: SyncSender<EngineMemoryOutcome>,
    expires: Instant,
    deadline: u64,
    budget: MemoryReadBudget,
    cancelled: std::sync::Arc<AtomicBool>,
}

pub(crate) type RecallBackend = (
    MemoryBinding,
    MemoryReadBudget,
    Box<dyn MemoryKernel + Send>,
);

pub(crate) struct CognitionMemory {
    bindings: Vec<(MemoryBinding, MemoryReadBudget)>,
    sender: RecallSender,
    requests: Receiver<RecallRequest>,
    jobs: SyncSender<RecallWork>,
    results: Receiver<Result<Vec<RecalledEvidence>, InvestigationError>>,
    active_attempt: Option<AttemptRef>,
    attempt: Option<AttemptMemory>,
    pending: Option<PendingRecall>,
    busy: bool,
}

struct AttemptMemory {
    attempt: AttemptRef,
    backend: usize,
    session_id: Option<String>,
    budget: AttemptMemoryBudget,
}

impl CognitionMemory {
    pub(crate) fn start(mut backends: Vec<RecallBackend>) -> Result<Self, IngressError> {
        let (send, requests) = mpsc::sync_channel(1);
        let (jobs, work) = mpsc::sync_channel::<RecallWork>(1);
        let (finished, results) = mpsc::sync_channel(1);
        let bindings = backends
            .iter()
            .map(|(binding, budget, _)| (binding.clone(), *budget))
            .collect();
        thread::Builder::new()
            .name("aelia-memory-recall".into())
            .spawn(move || {
                while let Ok(work) = work.recv() {
                    let remaining = work.expires.saturating_duration_since(Instant::now());
                    let result = if remaining.is_zero() {
                        Err(InvestigationError::Deadline)
                    } else if work.cancelled.load(Ordering::Acquire) {
                        Err(ProviderError::StaleAttempt.into())
                    } else if let Some((binding, _, backend)) = backends.get_mut(work.backend) {
                        backend
                            .recall_bounded(binding, &work.query, work.budget, remaining)
                            .map_err(Into::into)
                    } else {
                        Err(ProviderError::ScopeDenied.into())
                    };
                    if finished.send(result).is_err() {
                        break;
                    }
                }
            })
            .map_err(|_| IngressError::Unavailable)?;
        Ok(Self {
            bindings,
            sender: send,
            requests,
            jobs,
            results,
            active_attempt: None,
            attempt: None,
            pending: None,
            busy: false,
        })
    }

    pub(crate) fn sender(&self) -> RecallSender {
        self.sender.clone()
    }

    pub(crate) fn interrupt(&mut self) {
        if let Some(pending) = self.pending.take() {
            pending.cancelled.store(true, Ordering::Release);
            let _ = pending.reply.try_send(EngineMemoryOutcome::StaleAttempt);
        }
    }

    pub(crate) fn published_is_current<E: EnginePort>(
        &self,
        controller: &Controller<E>,
        attempt: AttemptRef,
        now: u64,
    ) -> bool {
        self.attempt.as_ref().is_none_or(|active| {
            let published = active.budget.published();
            let (binding, _) = &self.bindings[active.backend];
            active.attempt != attempt
                || published.is_empty()
                || (controller
                    .memory_read_deadline(attempt, binding, now)
                    .is_ok()
                    && published.iter().all(|source| {
                        controller.store().memory_evidence_current(binding, source) == Ok(true)
                    }))
        })
    }

    pub(crate) fn service<E: EnginePort>(
        &mut self,
        controller: &Controller<E>,
        active: Option<AttemptRef>,
        now: u64,
    ) {
        if self.active_attempt != active {
            self.interrupt();
            self.active_attempt = active;
            self.attempt = active.and_then(|attempt| {
                let context = controller
                    .store()
                    .task(attempt.task_id)
                    .ok()
                    .flatten()?
                    .context?;
                let backend = self
                    .bindings
                    .iter()
                    .position(|(binding, _)| binding.conversation == context.scope)?;
                let budget = controller.attempt_recall_budget(attempt, self.bindings[backend].1);
                Some(AttemptMemory {
                    attempt,
                    backend,
                    session_id: None,
                    budget: AttemptMemoryBudget::new(budget),
                })
            });
        }
        if self.busy {
            match self.results.try_recv() {
                Ok(result) => {
                    self.busy = false;
                    if let Some(pending) = self.pending.take() {
                        let outcome = self.finish_read(controller, &pending, result, now);
                        let _ = pending.reply.try_send(outcome);
                    }
                }
                Err(TryRecvError::Disconnected) => {
                    self.busy = false;
                    if let Some(pending) = self.pending.take() {
                        let _ = pending.reply.try_send(EngineMemoryOutcome::Unavailable);
                    }
                }
                Err(TryRecvError::Empty) => {
                    if let Some(pending) = &self.pending
                        && let Err(error) = self.check_read(controller, pending, now)
                    {
                        let pending = self.pending.take().expect("pending recall");
                        pending.cancelled.store(true, Ordering::Release);
                        let _ = pending.reply.try_send(memory_error(error));
                    }
                }
            }
        }
        if let Ok(work) = self.requests.try_recv()
            && let Err((reply, outcome)) = self.dispatch(controller, work, now)
        {
            let _ = reply.try_send(outcome);
        }
    }

    fn dispatch<E: EnginePort>(
        &mut self,
        controller: &Controller<E>,
        work: RecallRequest,
        now: u64,
    ) -> Result<(), (SyncSender<EngineMemoryOutcome>, EngineMemoryOutcome)> {
        let RecallRequest {
            request,
            session_id,
            expires,
            reply,
        } = work;
        let attempt = request.attempt;
        let result = (|| {
            if self.active_attempt != Some(attempt)
                || request.session_id != session_id
                || !valid_perception_id(&session_id)
            {
                return Err(EngineMemoryOutcome::StaleAttempt);
            }
            let Some(active) = self.attempt.as_mut() else {
                return Err(controller.unregistered_memory_outcome(attempt, now));
            };
            if active
                .session_id
                .as_ref()
                .is_some_and(|id| id != &session_id)
            {
                return Err(EngineMemoryOutcome::StaleAttempt);
            }
            let deadline = controller
                .memory_read_deadline(attempt, &self.bindings[active.backend].0, now)
                .map_err(memory_error)?;
            if self.busy {
                return Err(EngineMemoryOutcome::Unavailable);
            }
            let wall = Duration::from_millis(deadline.saturating_sub(now));
            let started = Instant::now();
            let expires = started.checked_add(wall).unwrap_or(expires).min(expires);
            if expires <= started {
                return Err(EngineMemoryOutcome::Deadline);
            }
            active.session_id = Some(session_id);
            let budget = active.budget.reserve(&request)?;
            let cancelled = std::sync::Arc::new(AtomicBool::new(false));
            self.jobs
                .try_send(RecallWork {
                    backend: active.backend,
                    query: request.query,
                    budget,
                    expires,
                    cancelled: cancelled.clone(),
                })
                .map_err(|_| EngineMemoryOutcome::Unavailable)?;
            self.busy = true;
            Ok((expires, deadline, budget, cancelled))
        })();
        match result {
            Ok((expires, deadline, budget, cancelled)) => {
                self.pending = Some(PendingRecall {
                    attempt,
                    reply,
                    expires,
                    deadline,
                    budget,
                    cancelled,
                });
                Ok(())
            }
            Err(error) => Err((reply, error)),
        }
    }

    fn check_read<E: EnginePort>(
        &self,
        controller: &Controller<E>,
        pending: &PendingRecall,
        now: u64,
    ) -> Result<(), InvestigationError> {
        if now >= pending.deadline || Instant::now() >= pending.expires {
            return Err(InvestigationError::Deadline);
        }
        let active = self
            .attempt
            .as_ref()
            .filter(|active| active.attempt == pending.attempt)
            .ok_or(ProviderError::StaleAttempt)?;
        if controller.memory_read_deadline(
            pending.attempt,
            &self.bindings[active.backend].0,
            now,
        )? != pending.deadline
        {
            return Err(ProviderError::StaleAttempt.into());
        }
        Ok(())
    }

    fn finish_read<E: EnginePort>(
        &mut self,
        controller: &Controller<E>,
        pending: &PendingRecall,
        result: Result<Vec<RecalledEvidence>, InvestigationError>,
        now: u64,
    ) -> EngineMemoryOutcome {
        let evidence = self
            .check_read(controller, pending, now)
            .and(result)
            .and_then(|items| {
                let active = self
                    .attempt
                    .as_ref()
                    .filter(|active| active.attempt == pending.attempt)
                    .ok_or(ProviderError::StaleAttempt)?;
                controller
                    .filter_attempt_evidence(
                        &self.bindings[active.backend].0,
                        pending.budget,
                        items,
                        active.budget.published(),
                    )
                    .map_err(InvestigationError::from)
            })
            .and_then(|evidence| {
                let active = self.attempt.as_ref().ok_or(ProviderError::StaleAttempt)?;
                let evidence = controller.with_belief_reviews(
                    &self.bindings[active.backend].0,
                    pending.budget,
                    evidence,
                    now,
                )?;
                self.check_read(controller, pending, now)?;
                Ok(evidence)
            });
        match evidence {
            Ok(evidence) => self
                .attempt
                .as_mut()
                .expect("checked active attempt")
                .budget
                .accept(evidence),
            Err(error) => memory_error(error),
        }
    }
}

impl Drop for CognitionMemory {
    fn drop(&mut self) {
        self.interrupt();
    }
}
