use super::polling::{
    Disposition, PendingAction, PollCheckpoint, PollError, PollingState, ReplayEvidence,
};
use super::transport::{TelegramTransport, TransportError};
use serde_json::Value;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_ATTEMPT: AtomicU64 = AtomicU64::new(1);

#[derive(Debug)]
pub enum PollFetchError {
    Runtime(RuntimeError),
    Transport(TransportError),
}

#[derive(Debug, PartialEq, Eq)]
pub enum RuntimeError {
    Poll(PollError),
    InvalidUpdate,
    CheckpointFailed,
    Halted,
    TerminalReplayRequiresCommit,
    InvalidDriverState,
}

impl From<PollError> for RuntimeError {
    fn from(error: PollError) -> Self {
        Self::Poll(error)
    }
}

#[derive(Clone)]
pub struct PendingBatch {
    updates: std::sync::Arc<[Value]>,
}

impl PendingBatch {
    pub fn new(updates: Vec<Value>) -> Self {
        Self {
            updates: updates.into(),
        }
    }

    pub fn get(&self, action: PendingAction) -> Option<&Value> {
        let id = match action {
            PendingAction::Process(id)
            | PendingAction::Retry(id)
            | PendingAction::Reconcile(id) => id,
            PendingAction::Done => return None,
        };
        self.updates
            .binary_search_by_key(&id, |update| {
                update
                    .get("update_id")
                    .and_then(Value::as_i64)
                    .unwrap_or_default()
            })
            .ok()
            .map(|index| &self.updates[index])
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum AdmissionOutcome {
    Ignored,
    Queued,
    AwaitingCompletion,
    Retry,
    Disconnected,
}

#[derive(Clone)]
pub struct PendingAdmission {
    update: Value,
    queued: bool,
    correlation: Option<crate::platform::ingress::AdmissionCorrelation>,
    own_actor_id: Option<i64>,
}

impl PendingAdmission {
    pub fn new(id: i64, update: Value) -> Result<Self, RuntimeError> {
        if id <= 0 || update.get("update_id").and_then(Value::as_i64) != Some(id) {
            return Err(RuntimeError::InvalidUpdate);
        }
        Ok(Self {
            update,
            queued: false,
            correlation: None,
            own_actor_id: None,
        })
    }

    pub fn try_admit(
        &mut self,
        policy: &aelia_core::perception::PerceptionPolicy<'_>,
        account: &str,
        observed_at: u64,
        sender: &crate::platform::queue::AdmissionSender<crate::platform::ingress::AdmittedMessage>,
    ) -> Result<AdmissionOutcome, crate::platform::ingress::IngressError> {
        if self.queued {
            return Ok(AdmissionOutcome::AwaitingCompletion);
        }
        let Some(mut message) =
            crate::platform::ingress::telegram_ingress(policy, account, &self.update, observed_at)?
        else {
            return Ok(AdmissionOutcome::Ignored);
        };
        if let Some(own) = self.own_actor_id
            && message
                .event
                .actor
                .as_ref()
                .is_some_and(|actor| actor.as_str().parse::<i64>().ok() == Some(own))
        {
            return Ok(AdmissionOutcome::Ignored);
        }
        if let Some(correlation) = &self.correlation {
            message.correlation = Some(correlation.clone());
        }
        Ok(match sender.try_send(message) {
            Ok(()) => {
                self.queued = true;
                AdmissionOutcome::Queued
            }
            Err(crate::platform::queue::EnqueueError::Full(_)) => AdmissionOutcome::Retry,
            Err(crate::platform::queue::EnqueueError::Disconnected(_)) => {
                AdmissionOutcome::Disconnected
            }
        })
    }
}

#[derive(Clone)]
pub struct TelegramDriver {
    runtime: PollRuntime,
    account: String,
    batch: Option<PendingBatch>,
    action: PendingAction,
    admission: Option<PendingAdmission>,
    admitted: bool,
    own_actor_id: Option<i64>,
}

impl TelegramDriver {
    pub fn new(state: PollingState) -> Self {
        let account = state.checkpoint().account;
        Self {
            runtime: PollRuntime::new(state),
            account,
            batch: None,
            action: PendingAction::Done,
            admission: None,
            admitted: false,
            own_actor_id: None,
        }
    }

    pub fn set_own_actor_id(&mut self, actor: Option<i64>) {
        self.own_actor_id = actor.filter(|actor| *actor > 0);
    }

    pub fn fetch(
        &mut self,
        transport: &TelegramTransport,
        now: impl Fn() -> u64,
        timeout_seconds: u8,
    ) -> Result<PendingAction, PollFetchError> {
        if self.action != PendingAction::Done {
            return Err(PollFetchError::Runtime(RuntimeError::InvalidDriverState));
        }
        let (updates, action) = self.runtime.fetch(transport, now, timeout_seconds)?;
        self.batch = Some(PendingBatch::new(updates));
        self.action = action;
        Ok(action)
    }

    pub fn account(&self) -> &str {
        &self.account
    }

    pub fn action(&self) -> PendingAction {
        self.action
    }

    pub fn pending_count(&self) -> usize {
        self.runtime.state.pending_count()
    }

    pub fn checkpoint(&self) -> PollCheckpoint {
        self.runtime.state.checkpoint()
    }

    pub fn receive_updates(
        &mut self,
        updates: Vec<Value>,
        now: u64,
    ) -> Result<PendingAction, RuntimeError> {
        if self.action != PendingAction::Done {
            return Err(RuntimeError::InvalidDriverState);
        }
        let action = self.runtime.receive_batch(&updates, now)?;
        self.batch = Some(PendingBatch::new(updates));
        self.action = action;
        Ok(action)
    }

    pub fn begin_poll(&mut self, now: u64) -> Result<Option<i64>, RuntimeError> {
        if self.action != PendingAction::Done {
            return Err(RuntimeError::InvalidDriverState);
        }
        self.runtime.begin_poll(now)
    }

    pub fn cancel_poll(&mut self) -> Result<(), RuntimeError> {
        self.runtime.cancel_poll()
    }

    pub fn reconcile(
        &mut self,
        evidence: ReplayEvidence,
        persist: impl FnOnce(&PollCheckpoint) -> Result<(), ()>,
    ) -> Result<PendingAction, RuntimeError> {
        let PendingAction::Reconcile(id) = self.action else {
            return Err(RuntimeError::InvalidDriverState);
        };
        self.action = if evidence == ReplayEvidence::AlreadyTerminal {
            self.runtime.reconcile_terminal(id, persist)?
        } else {
            self.runtime.reconcile(id, evidence)?
        };
        Ok(self.action)
    }

    pub fn admit(
        &mut self,
        policy: &aelia_core::perception::PerceptionPolicy<'_>,
        observed_at: u64,
        sender: &crate::platform::queue::AdmissionSender<crate::platform::ingress::AdmittedMessage>,
    ) -> Result<AdmissionOutcome, DriverAdmissionError> {
        let PendingAction::Process(id) = self.action else {
            return Err(DriverAdmissionError::Runtime(
                RuntimeError::InvalidDriverState,
            ));
        };
        if self.admission.is_none() {
            let update = self
                .batch
                .as_ref()
                .and_then(|batch| batch.get(self.action))
                .ok_or(DriverAdmissionError::Runtime(RuntimeError::InvalidUpdate))?;
            let mut admission =
                PendingAdmission::new(id, update.clone()).map_err(DriverAdmissionError::Runtime)?;
            admission.own_actor_id = self.own_actor_id;
            let attempt = NEXT_ATTEMPT
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                    value.checked_add(1)
                })
                .map_err(|_| DriverAdmissionError::Runtime(RuntimeError::InvalidDriverState))?;
            admission.correlation = Some(
                crate::platform::ingress::AdmissionCorrelation::TelegramAttempt {
                    update_id: id,
                    attempt,
                },
            );
            self.admission = Some(admission);
        }
        let outcome = self
            .admission
            .as_mut()
            .expect("admission initialized")
            .try_admit(policy, &self.account, observed_at, sender)
            .map_err(DriverAdmissionError::Ingress)?;
        if matches!(
            outcome,
            AdmissionOutcome::Ignored | AdmissionOutcome::Queued
        ) {
            self.admitted = true;
        }
        Ok(outcome)
    }

    pub fn commit_ignored(
        &mut self,
        id: i64,
        persist: impl FnOnce(&PollCheckpoint) -> Result<(), aelia_domain::IngressError>,
    ) -> Result<(), aelia_domain::IngressError> {
        if self.action != PendingAction::Process(id)
            || !self.admitted
            || self
                .admission
                .as_ref()
                .is_some_and(|admission| admission.queued)
        {
            return Err(aelia_domain::IngressError::Invalid);
        }
        let candidate = self
            .runtime
            .terminal_candidate(id)
            .map_err(|_| aelia_domain::IngressError::Invalid)?;
        persist(&candidate)?;
        self.complete(id, |_, checkpoint| {
            (checkpoint == &candidate).then_some(()).ok_or(())
        })
        .map_err(|_| aelia_domain::IngressError::Unavailable)?;
        Ok(())
    }

    pub fn commit_replayed(
        &mut self,
        persist: impl FnOnce(&PollCheckpoint) -> Result<(), aelia_domain::IngressError>,
    ) -> Result<(), aelia_domain::IngressError> {
        let PendingAction::Reconcile(id) = self.action else {
            return Err(aelia_domain::IngressError::Invalid);
        };
        let candidate = self
            .runtime
            .state
            .terminal_candidate(id, true)
            .map_err(|_| aelia_domain::IngressError::Invalid)?;
        persist(&candidate)?;
        self.reconcile(ReplayEvidence::AlreadyTerminal, |checkpoint| {
            (checkpoint == &candidate).then_some(()).ok_or(())
        })
        .map_err(|_| aelia_domain::IngressError::Unavailable)?;
        Ok(())
    }

    pub fn commit_attempt(
        &mut self,
        correlation: &crate::platform::ingress::AdmissionCorrelation,
        persist: impl FnOnce(
            &PollCheckpoint,
        )
            -> Result<aelia_domain::IngressReceipt, aelia_domain::IngressError>,
    ) -> Result<aelia_domain::IngressReceipt, aelia_domain::IngressError> {
        let crate::platform::ingress::AdmissionCorrelation::TelegramAttempt { update_id, .. } =
            correlation
        else {
            return Err(aelia_domain::IngressError::Invalid);
        };
        if !self.admission.as_ref().is_some_and(|admission| {
            admission.queued && admission.correlation.as_ref() == Some(correlation)
        }) {
            return Err(aelia_domain::IngressError::Invalid);
        }
        let candidate = self
            .runtime
            .terminal_candidate(*update_id)
            .map_err(|_| aelia_domain::IngressError::Invalid)?;
        match persist(&candidate) {
            Ok(receipt) => {
                self.complete_attempt(correlation, |_, checkpoint| {
                    (checkpoint == &candidate).then_some(()).ok_or(())
                })
                .map_err(|_| aelia_domain::IngressError::Unavailable)?;
                Ok(receipt)
            }
            Err(error) => {
                self.retry_completion(correlation)
                    .map_err(|_| aelia_domain::IngressError::Unavailable)?;
                Err(error)
            }
        }
    }

    pub fn retry_from_prefix(&mut self) -> Result<(), RuntimeError> {
        if self
            .admission
            .as_ref()
            .is_some_and(|admission| admission.queued)
        {
            return Err(RuntimeError::InvalidDriverState);
        }
        self.runtime.retry_from_prefix()?;
        self.batch = None;
        self.action = PendingAction::Done;
        self.admission = None;
        self.admitted = false;
        Ok(())
    }

    pub fn retry_completion(
        &mut self,
        correlation: &crate::platform::ingress::AdmissionCorrelation,
    ) -> Result<PendingAction, RuntimeError> {
        if !self.admission.as_ref().is_some_and(|admission| {
            admission.queued && admission.correlation.as_ref() == Some(correlation)
        }) {
            return Err(RuntimeError::InvalidDriverState);
        }
        self.admission = None;
        self.admitted = false;
        Ok(self.action)
    }

    pub fn complete_attempt(
        &mut self,
        correlation: &crate::platform::ingress::AdmissionCorrelation,
        persist: impl FnOnce(i64, &PollCheckpoint) -> Result<(), ()>,
    ) -> Result<PendingAction, RuntimeError> {
        let crate::platform::ingress::AdmissionCorrelation::TelegramAttempt { update_id, .. } =
            correlation
        else {
            return Err(RuntimeError::InvalidDriverState);
        };
        if !self.admission.as_ref().is_some_and(|admission| {
            admission.queued && admission.correlation.as_ref() == Some(correlation)
        }) {
            return Err(RuntimeError::InvalidDriverState);
        }
        self.finish(*update_id, persist)
    }

    pub fn complete(
        &mut self,
        id: i64,
        persist: impl FnOnce(i64, &PollCheckpoint) -> Result<(), ()>,
    ) -> Result<PendingAction, RuntimeError> {
        if self
            .admission
            .as_ref()
            .is_some_and(|admission| admission.queued)
        {
            return Err(RuntimeError::InvalidDriverState);
        }
        self.finish(id, persist)
    }

    fn finish(
        &mut self,
        id: i64,
        persist: impl FnOnce(i64, &PollCheckpoint) -> Result<(), ()>,
    ) -> Result<PendingAction, RuntimeError> {
        if self.action != PendingAction::Process(id) || !self.admitted {
            return Err(RuntimeError::InvalidDriverState);
        }
        self.action = self
            .runtime
            .complete_terminal(id, |checkpoint| persist(id, checkpoint))?;
        self.admission = None;
        self.admitted = false;
        Ok(self.action)
    }
}

#[derive(Debug)]
pub enum DriverAdmissionError {
    Runtime(RuntimeError),
    Ingress(crate::platform::ingress::IngressError),
}

#[derive(Clone)]
pub struct PollRuntime {
    state: PollingState,
    halted: bool,
}

impl PollRuntime {
    pub fn new(state: PollingState) -> Self {
        Self {
            state,
            halted: false,
        }
    }

    fn ensure_running(&self) -> Result<(), RuntimeError> {
        if self.halted {
            Err(RuntimeError::Halted)
        } else {
            Ok(())
        }
    }

    pub fn fetch(
        &mut self,
        transport: &TelegramTransport,
        now: impl Fn() -> u64,
        timeout_seconds: u8,
    ) -> Result<(Vec<Value>, PendingAction), PollFetchError> {
        let offset = self.begin_poll(now()).map_err(PollFetchError::Runtime)?;
        let updates = match transport.get_updates(offset, timeout_seconds) {
            Ok(updates) => updates,
            Err(error) => {
                self.cancel_poll().map_err(PollFetchError::Runtime)?;
                return Err(PollFetchError::Transport(error));
            }
        };
        match self.receive_batch(&updates, now()) {
            Ok(action) => Ok((updates, action)),
            Err(error) => {
                let _ = self.cancel_poll();
                Err(PollFetchError::Runtime(error))
            }
        }
    }

    pub fn begin_poll(&mut self, now: u64) -> Result<Option<i64>, RuntimeError> {
        self.ensure_running()?;
        Ok(self.state.begin_poll(now)?)
    }

    pub fn cancel_poll(&mut self) -> Result<(), RuntimeError> {
        self.ensure_running()?;
        Ok(self.state.cancel_poll()?)
    }

    pub fn reconcile_terminal(
        &mut self,
        id: i64,
        persist: impl FnOnce(&PollCheckpoint) -> Result<(), ()>,
    ) -> Result<PendingAction, RuntimeError> {
        self.ensure_running()?;
        let next = self.state.reconcile(id, ReplayEvidence::AlreadyTerminal)?;
        self.persist_checkpoint(persist)?;
        Ok(next)
    }

    fn persist_checkpoint(
        &mut self,
        persist: impl FnOnce(&PollCheckpoint) -> Result<(), ()>,
    ) -> Result<(), RuntimeError> {
        self.halted = true;
        persist(&self.state.checkpoint()).map_err(|_| RuntimeError::CheckpointFailed)?;
        self.halted = false;
        Ok(())
    }

    pub fn receive_batch(
        &mut self,
        updates: &[Value],
        now: u64,
    ) -> Result<PendingAction, RuntimeError> {
        self.ensure_running()?;
        if updates.len() > 100 {
            return Err(PollError::BatchTooLarge.into());
        }
        let bytes = updates.iter().try_fold(0usize, |total, update| {
            crate::platform::queue::value_weight(update, 0)
                .map(|weight| total.saturating_add(weight))
                .filter(|size| *size <= 2 * 1024 * 1024)
        });
        if bytes.is_none() {
            return Err(PollError::BatchTooLargeBytes.into());
        }
        let ids: Result<Vec<_>, _> = updates
            .iter()
            .map(|update| {
                update
                    .get("update_id")
                    .and_then(Value::as_i64)
                    .ok_or(RuntimeError::InvalidUpdate)
            })
            .collect();
        Ok(self.state.receive_batch(&ids?, now)?)
    }

    pub fn reconcile(
        &mut self,
        id: i64,
        evidence: ReplayEvidence,
    ) -> Result<PendingAction, RuntimeError> {
        self.ensure_running()?;
        if evidence == ReplayEvidence::AlreadyTerminal {
            return Err(RuntimeError::TerminalReplayRequiresCommit);
        }
        Ok(self.state.reconcile(id, evidence)?)
    }

    pub fn complete_retryable(&mut self, id: i64) -> Result<PendingAction, RuntimeError> {
        self.ensure_running()?;
        Ok(self.state.complete(id, Disposition::Retryable)?)
    }

    pub fn retry_from_prefix(&mut self) -> Result<(), RuntimeError> {
        self.ensure_running()?;
        Ok(self.state.retry_from_prefix()?)
    }

    pub fn terminal_candidate(&self, id: i64) -> Result<PollCheckpoint, RuntimeError> {
        self.ensure_running()?;
        Ok(self.state.terminal_candidate(id, false)?)
    }

    pub fn complete_terminal(
        &mut self,
        id: i64,
        persist: impl FnOnce(&PollCheckpoint) -> Result<(), ()>,
    ) -> Result<PendingAction, RuntimeError> {
        self.ensure_running()?;
        let next = self.state.complete(id, Disposition::Terminal)?;
        self.persist_checkpoint(persist)?;
        Ok(next)
    }
}
