use super::*;
use crate::runtime::memory::{AttemptMemoryBudget, memory_error};
use aelia_core::memory::investigation::{
    InvestigationError, InvestigationPlan, InvestigationReport,
};

impl<E: EnginePort> Controller<E> {
    pub(crate) fn attach_memory_read_binding(
        &mut self,
        binding: aelia_domain::MemoryBinding,
    ) -> Result<(), ControllerError> {
        if self.memory.is_some()
            || self
                .memory_read_bindings
                .iter()
                .any(|current| current.conversation == binding.conversation)
        {
            return Err(ControllerError::InvalidInput);
        }
        self.store.validate_provider_binding(&binding)?;
        self.memory_read_bindings.push(binding);
        Ok(())
    }
    pub(crate) fn claim_memory_work(
        &mut self,
        binding: &aelia_domain::MemoryBinding,
        now: u64,
    ) -> Result<Option<aelia_infra::memory::hindsight::worker::MemoryWork>, CommitError> {
        if !self.admits_observation() {
            return Ok(None);
        }
        let result = aelia_infra::memory::hindsight::worker::claim_memory_work(
            &mut self.store,
            binding,
            now,
            30_000,
        );
        if matches!(&result, Err(CommitError::Unavailable)) {
            self.lifecycle.update_health(Availability::default());
        }
        result
    }

    pub(crate) fn settle_memory_work(
        &mut self,
        completion: &aelia_infra::memory::hindsight::worker::MemoryCompletion,
        now: u64,
    ) -> Result<(), CommitError> {
        let result = aelia_infra::memory::hindsight::worker::settle_memory_work(
            &mut self.store,
            completion,
            now,
        );
        if result == Err(CommitError::Unavailable) {
            self.lifecycle.update_health(Availability::default());
        }
        result
    }
    pub fn investigate_memory(
        &self,
        attempt: aelia_domain::AttemptRef,
        memory: &mut (impl aelia_core::ports::memory::MemoryKernel + ?Sized),
        binding: &aelia_domain::MemoryBinding,
        query: &str,
        budget: aelia_domain::MemoryReadBudget,
        mut now: impl FnMut() -> u64,
    ) -> Result<Vec<aelia_core::context::Evidence>, ProviderError> {
        if !budget.is_valid() {
            return Err(ProviderError::InvalidRequest);
        }
        let context = self.memory_eligibility(attempt, binding, now())?;
        let results = memory.recall(binding, query, budget)?;
        if self.memory_eligibility(attempt, binding, now())? != context {
            return Err(ProviderError::StaleAttempt);
        }
        Ok(self
            .filter_attempt_evidence(binding, budget, results, &[])?
            .into_iter()
            .map(|item| {
                aelia_core::context::Evidence::from_retained(
                    &self.config.entity,
                    &item.provenance,
                    &item.text,
                )
                .with_source_time(item.time)
            })
            .collect())
    }

    pub fn recall_attempt_memory(
        &self,
        request: &aelia_domain::EngineMemoryRequest,
        memory: &mut (impl aelia_core::ports::memory::MemoryKernel + ?Sized),
        binding: &aelia_domain::MemoryBinding,
        budget: aelia_domain::MemoryReadBudget,
        timeout: Duration,
        now: impl FnMut() -> u64,
    ) -> Result<Vec<aelia_domain::EngineMemoryEvidence>, InvestigationError> {
        self.select_attempt_memory(request, memory, binding, (budget, &[]), timeout, now)
    }

    fn select_attempt_memory(
        &self,
        request: &aelia_domain::EngineMemoryRequest,
        memory: &mut (impl aelia_core::ports::memory::MemoryKernel + ?Sized),
        binding: &aelia_domain::MemoryBinding,
        (budget, published): (aelia_domain::MemoryReadBudget, &[aelia_domain::Provenance]),
        timeout: Duration,
        mut now: impl FnMut() -> u64,
    ) -> Result<Vec<aelia_domain::EngineMemoryEvidence>, InvestigationError> {
        let query = &request.query;
        if !budget.is_valid()
            || query.trim().is_empty()
            || query.len() > aelia_domain::ENGINE_MEMORY_MAX_QUERY_BYTES
        {
            return Err(ProviderError::InvalidRequest.into());
        }
        let mut check = self.memory_window(request.attempt, binding, timeout, &mut now)?;
        let result = memory.recall_bounded(binding, query, budget, check()?.0);
        let (_, reviewed_at) = check()?;
        let evidence = self.filter_attempt_evidence(binding, budget, result?, published)?;
        let evidence = self.with_belief_reviews(binding, budget, evidence, reviewed_at)?;
        check()?;
        Ok(evidence)
    }

    pub(crate) fn filter_attempt_evidence(
        &self,
        binding: &aelia_domain::MemoryBinding,
        budget: aelia_domain::MemoryReadBudget,
        items: Vec<aelia_domain::RecalledEvidence>,
        published: &[aelia_domain::Provenance],
    ) -> Result<Vec<aelia_domain::EngineMemoryEvidence>, ProviderError> {
        let mut evidence = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let mut available = budget.max_bytes;
        for item in items.into_iter().take(budget.max_items) {
            let source = item.provenance;
            if item.bank_id != binding.bank
                || item.text.trim().is_empty()
                || published.contains(&source)
            {
                continue;
            }
            let Some(current) = self
                .store
                .current_memory_source(binding, &source)
                .map_err(|_| ProviderError::Unavailable)?
            else {
                continue;
            };
            let item = aelia_domain::EngineMemoryEvidence {
                text: current.approved_text,
                provenance: source,
                time: current.time,
                reviews: Vec::new(),
            };
            let size = item.evidence_bytes();
            if size > available
                || !seen.insert((
                    item.provenance.source_id.clone(),
                    item.provenance.source_revision,
                    item.provenance.deletion_generation,
                ))
            {
                continue;
            }
            available -= size;
            evidence.push(item);
        }
        Ok(evidence)
    }

    pub(crate) fn with_belief_reviews(
        &self,
        binding: &aelia_domain::MemoryBinding,
        budget: aelia_domain::MemoryReadBudget,
        mut evidence: Vec<aelia_domain::EngineMemoryEvidence>,
        now: u64,
    ) -> Result<Vec<aelia_domain::EngineMemoryEvidence>, ProviderError> {
        if evidence.is_empty() {
            return Ok(evidence);
        }
        let sources: Vec<_> = evidence.iter().map(|item| &item.provenance).collect();
        let reviews = self
            .store
            .recalled_belief_reviews(binding, &sources, now)
            .map_err(|_| ProviderError::Unavailable)?;
        let mut available = budget.max_bytes.saturating_sub(
            evidence
                .iter()
                .map(aelia_domain::EngineMemoryEvidence::evidence_bytes)
                .sum(),
        );
        for review in reviews {
            let Some(item) = evidence
                .iter_mut()
                .find(|item| review.supporting.contains(&item.provenance))
            else {
                continue;
            };
            let base = item.evidence_bytes();
            item.reviews.push(review);
            let cost = item.evidence_bytes().saturating_sub(base);
            if cost <= available {
                available -= cost;
            } else {
                item.reviews.pop();
            }
        }
        Ok(evidence)
    }

    pub(crate) fn attempt_recall_budget(
        &self,
        attempt: aelia_domain::AttemptRef,
        mut configured: aelia_domain::MemoryReadBudget,
    ) -> aelia_domain::MemoryReadBudget {
        let extended = self
            .store
            .task(attempt.task_id)
            .ok()
            .flatten()
            .filter(|record| record.attempt == attempt.attempt_id && record.fence == attempt.fence)
            .and_then(|record| record.context)
            .is_some_and(|context| {
                !context
                    .grant_refs
                    .iter()
                    .any(|grant| grant == "memory-budget:default")
            });
        if !extended {
            configured.max_recall_tokens = configured
                .max_recall_tokens
                .min(aelia_domain::MemoryReadBudget::RECALL.max_recall_tokens);
        }
        configured
    }

    pub(crate) fn memory_read_deadline(
        &self,
        attempt: AttemptRef,
        binding: &aelia_domain::MemoryBinding,
        now: u64,
    ) -> Result<u64, InvestigationError> {
        let (_, deadline) = self.memory_authority(attempt, binding)?;
        if now >= deadline {
            return Err(InvestigationError::Deadline);
        }
        Ok(deadline)
    }

    pub fn investigate_memory_plan<'a>(
        &self,
        attempt: AttemptRef,
        memory: &mut (impl aelia_core::ports::memory::MemoryKernel + ?Sized),
        binding: &aelia_domain::MemoryBinding,
        plan: InvestigationPlan<'a>,
        mut now: impl FnMut() -> u64,
    ) -> Result<InvestigationReport<'a>, InvestigationError> {
        let mut check = self.memory_window(
            attempt,
            binding,
            Duration::from_millis(plan.max_wall_ms),
            &mut now,
        )?;
        let report =
            aelia_core::memory::investigation::investigate(binding, plan, |query, budget| {
                let (timeout, _) = check()?;
                let result = memory.recall_bounded(binding, query, budget, timeout);
                check()?;
                let mut current = Vec::new();
                for mut item in result?.into_iter().take(budget.max_items) {
                    if item.bank_id != binding.bank {
                        continue;
                    }
                    let Some(text) = self
                        .store
                        .current_memory_source_text(binding, &item.provenance)
                        .map_err(|_| ProviderError::Unavailable)?
                    else {
                        continue;
                    };
                    item.text = text;
                    item.provider_id = None;
                    current.push(item);
                }
                Ok(current)
            })?;
        for item in &report.evidence {
            if !self
                .store
                .memory_evidence_current(binding, &item.provenance)
                .map_err(|_| ProviderError::Unavailable)?
            {
                return Err(ProviderError::ProvenanceMissing.into());
            }
        }
        check()?;
        Ok(report)
    }

    fn memory_window<'a>(
        &'a self,
        attempt: AttemptRef,
        binding: &'a aelia_domain::MemoryBinding,
        timeout: Duration,
        now: &'a mut impl FnMut() -> u64,
    ) -> Result<impl FnMut() -> Result<(Duration, u64), InvestigationError> + 'a, InvestigationError>
    {
        if timeout.is_zero() {
            return Err(InvestigationError::Deadline);
        }
        let started = Instant::now();
        let mut logical_now = now();
        let (context, task_deadline) = self.memory_authority(attempt, binding)?;
        let wall = timeout.min(Duration::from_millis(context.budget.max_wall_ms));
        let budget_ms = u64::try_from(wall.as_millis()).unwrap_or(u64::MAX);
        let deadline = task_deadline.min(logical_now.saturating_add(budget_ms));
        Ok(move || {
            let (current, current_deadline) = self.memory_authority(attempt, binding)?;
            if current != context || current_deadline != task_deadline {
                return Err(ProviderError::StaleAttempt.into());
            }
            logical_now = logical_now.max(now());
            let remaining = wall
                .saturating_sub(started.elapsed())
                .min(Duration::from_millis(deadline.saturating_sub(logical_now)));
            if remaining.is_zero() {
                return Err(InvestigationError::Deadline);
            }
            Ok((remaining, logical_now))
        })
    }

    fn memory_eligibility(
        &self,
        attempt: AttemptRef,
        binding: &aelia_domain::MemoryBinding,
        now_ms: u64,
    ) -> Result<aelia_domain::TaskContext, ProviderError> {
        let (context, deadline) = self.memory_authority(attempt, binding)?;
        if now_ms >= deadline {
            return Err(ProviderError::StaleAttempt);
        }
        Ok(context)
    }

    pub(crate) fn unregistered_memory_outcome(
        &self,
        attempt: AttemptRef,
        now: u64,
    ) -> aelia_domain::EngineMemoryOutcome {
        use aelia_domain::EngineMemoryOutcome as Outcome;
        let (context, deadline) = match self.current_memory_attempt(attempt) {
            Ok(current) => current,
            Err(error) => return memory_error(error.into()),
        };
        if now >= deadline {
            return Outcome::Deadline;
        }
        match self.store.memory_binding_for_scope(context.scope.as_ref()) {
            Ok(Some(binding)) if context.grant_refs.contains(&memory_grant(&binding)) => {
                Outcome::Unavailable
            }
            Ok(_) => Outcome::Denied,
            Err(_) => Outcome::Unavailable,
        }
    }

    fn current_memory_attempt(
        &self,
        attempt: AttemptRef,
    ) -> Result<(aelia_domain::TaskContext, u64), ProviderError> {
        self.require_ready()
            .map_err(|_| ProviderError::Unavailable)?;
        let record = self
            .store
            .task(attempt.task_id)
            .map_err(|_| ProviderError::Unavailable)?
            .ok_or(ProviderError::StaleAttempt)?;
        if record.state != TaskState::Running
            || record.attempt != attempt.attempt_id
            || record.fence != attempt.fence
        {
            return Err(ProviderError::StaleAttempt);
        }
        let context = record.context.ok_or(ProviderError::ScopeDenied)?;
        if self
            .store
            .identity_revision()
            .map_err(|_| ProviderError::Unavailable)?
            != context.identity_revision
            || self
                .store
                .current_state()
                .map_err(|_| ProviderError::Unavailable)?
                .revision
                != context.state_revision
        {
            return Err(ProviderError::StaleAttempt);
        }
        Ok((context, record.deadline))
    }

    fn memory_authority(
        &self,
        attempt: AttemptRef,
        binding: &aelia_domain::MemoryBinding,
    ) -> Result<(aelia_domain::TaskContext, u64), ProviderError> {
        let (context, deadline) = self.current_memory_attempt(attempt)?;
        if context.scope != binding.conversation
            || !context.grant_refs.contains(&memory_grant(binding))
        {
            return Err(ProviderError::ScopeDenied);
        }
        self.store
            .validate_provider_binding(binding)
            .map_err(|error| match error {
                CommitError::InvalidInput => ProviderError::ScopeDenied,
                _ => ProviderError::Unavailable,
            })?;
        Ok((context, deadline))
    }

    pub fn reflect_memory(
        &self,
        attempt: aelia_domain::AttemptRef,
        memory: &mut impl aelia_core::ports::memory::MemoryKernel,
        binding: &aelia_domain::MemoryBinding,
        query: &str,
        budget: aelia_domain::MemoryReadBudget,
        now: impl Fn() -> u64,
    ) -> Result<aelia_domain::ReflectionProposal, ProviderError> {
        let context = self.memory_eligibility(attempt, binding, now())?;
        let proposal = memory.reflect(binding, query, budget)?;
        if self.memory_eligibility(attempt, binding, now())? != context {
            return Err(ProviderError::StaleAttempt);
        }
        if proposal.bank_revision != binding.revision
            || proposal.evidence.is_empty()
            || proposal.evidence.len() > budget.max_items
            || proposal.text.len() > budget.max_bytes
        {
            return Err(ProviderError::ProvenanceMissing);
        }
        for source in &proposal.evidence {
            if !self
                .store
                .memory_evidence_current(binding, source)
                .map_err(|_| ProviderError::Unavailable)?
            {
                return Err(ProviderError::ProvenanceMissing);
            }
        }
        Ok(proposal)
    }
    pub fn attach_local_memory<M>(
        &mut self,
        binding: aelia_domain::MemoryBinding,
        memory: M,
    ) -> Result<(), ControllerError>
    where
        M: aelia_core::ports::memory::MemoryKernel + Send + 'static,
    {
        if binding.conversation.is_some()
            || self.memory.is_some()
            || !self.memory_read_bindings.is_empty()
        {
            return Err(ControllerError::InvalidInput);
        }
        self.store.validate_provider_binding(&binding)?;
        self.memory = Some((binding, Box::new(memory)));
        Ok(())
    }

    pub fn ingest_local_with_memory(
        &mut self,
        speaker: &str,
        text: &str,
        request_id: &str,
        query: &str,
        now: u64,
    ) -> Result<IngestOutcome, ControllerError> {
        if self.memory.is_none() || query.trim().is_empty() || query.len() > 1024 {
            return Err(ControllerError::InvalidInput);
        }
        let entity = self.config.entity.as_str().to_owned();
        let start = std::time::Instant::now();
        self.ingest_local_turn(
            Some(speaker),
            Some(&entity),
            text,
            request_id,
            LocalTurnOptions {
                memory_query: Some(query),
                ..LocalTurnOptions::default()
            },
            || now.saturating_add(start.elapsed().as_millis() as u64),
        )
    }
}

pub struct TaskMemorySink<E: EnginePort, M> {
    controller: Controller<E>,
    memory: M,
    binding: aelia_domain::MemoryBinding,
    attempt: AttemptRef,
    session_id: String,
    clock: Box<dyn Fn() -> u64 + Send>,
    budget: AttemptMemoryBudget,
}

impl<E: EnginePort, M: aelia_core::ports::memory::MemoryKernel> TaskMemorySink<E, M> {
    pub fn new(
        controller: Controller<E>,
        memory: M,
        binding: aelia_domain::MemoryBinding,
        request: &EngineRequest,
        budget: aelia_domain::MemoryReadBudget,
        clock: impl Fn() -> u64 + Send + 'static,
    ) -> Result<Self, ProviderError> {
        let record = controller
            .store
            .task(request.attempt.task_id)
            .map_err(|_| ProviderError::Unavailable)?
            .ok_or(ProviderError::StaleAttempt)?;
        let context = record.context.ok_or(ProviderError::StaleAttempt)?;
        if !budget.is_valid() || !valid_perception_id(&request.session_id) || !binding.is_valid() {
            return Err(ProviderError::InvalidRequest);
        }
        if request.entity != controller.config.entity
            || context.context_ref.as_deref() != Some(request.context_ref.as_str())
            || request.deadline_unix_ms != record.deadline
            || request.identity_revision != context.identity_revision
            || request.state_revision != context.state_revision
            || record.state != TaskState::Running
            || record.attempt != request.attempt.attempt_id
            || record.fence != request.attempt.fence
        {
            return Err(ProviderError::StaleAttempt);
        }
        let budget = controller.attempt_recall_budget(request.attempt, budget);
        Ok(Self {
            controller,
            memory,
            binding,
            attempt: request.attempt,
            session_id: request.session_id.clone(),
            clock: Box::new(clock),
            budget: AttemptMemoryBudget::new(budget),
        })
    }
}

impl<E, M> aelia_domain::CapabilitySink for TaskMemorySink<E, M>
where
    E: EnginePort + Send,
    M: aelia_core::ports::memory::MemoryKernel + Send,
{
    fn rejected(&mut self, _: aelia_domain::EngineCapabilityRequest) {}

    fn investigate(
        &mut self,
        request: aelia_domain::EngineMemoryRequest,
        remaining: Duration,
    ) -> aelia_domain::EngineMemoryOutcome {
        if request.attempt != self.attempt || request.session_id != self.session_id {
            return aelia_domain::EngineMemoryOutcome::StaleAttempt;
        }
        let budget = match self.budget.reserve(&request) {
            Ok(budget) => budget,
            Err(error) => return error,
        };
        match self.controller.select_attempt_memory(
            &request,
            &mut self.memory,
            &self.binding,
            (budget, self.budget.published()),
            remaining,
            &self.clock,
        ) {
            Ok(evidence) => self.budget.accept(evidence),
            Err(error) => memory_error(error),
        }
    }
}

pub(super) fn memory_grant(binding: &aelia_domain::MemoryBinding) -> String {
    format!("memory:{}:{}", binding.bank, binding.revision)
}
