use super::HindsightConfig;
use crate::storage::{MemoryJob, MemoryJobResult, MemoryWorkKind, SqliteStore};
use crate::transport::ProviderTransport;
use aelia_core::ports::memory::MemoryKernel;
use aelia_domain::{
    CommitError, MemoryBinding, MemoryReadBudget, ProviderError, RecalledEvidence,
    ReflectionProposal,
};
use std::{collections::HashSet, time::Duration};

pub trait MemoryDispatch {
    fn dispatch_job(&self, work: MemoryWork) -> MemoryCompletion;
}

impl<T: ProviderTransport> MemoryDispatch for HindsightWorker<T> {
    fn dispatch_job(&self, work: MemoryWork) -> MemoryCompletion {
        self.dispatch(work)
    }
}

pub fn claim_memory_work(
    store: &mut SqliteStore,
    binding: &MemoryBinding,
    now_ms: u64,
    lease_ms: u64,
) -> Result<Option<MemoryWork>, CommitError> {
    let Some(job) = store.claim_memory_job(binding, now_ms, lease_ms)? else {
        return Ok(None);
    };
    let text = if job.kind() == MemoryWorkKind::Submit {
        store.memory_job_text(binding, &job, now_ms)?
    } else {
        None
    };
    Ok(Some(MemoryWork { job, text }))
}

pub fn settle_memory_work(
    store: &mut SqliteStore,
    completion: &MemoryCompletion,
    now_ms: u64,
) -> Result<(), CommitError> {
    store.settle_memory_job(&completion.0, completion.1.clone(), now_ms)
}

pub fn finish_memory_work(
    store: &mut SqliteStore,
    completion: MemoryCompletion,
    now_ms: u64,
) -> Result<(), CommitError> {
    settle_memory_work(store, &completion, now_ms)
}

pub struct MemoryWork {
    job: MemoryJob,
    text: Option<String>,
}

pub struct MemoryCompletion(MemoryJob, MemoryJobResult);

pub struct HindsightWorker<T> {
    config: HindsightConfig,
    transport: T,
}

impl<T: ProviderTransport> HindsightWorker<T> {
    pub fn new(config: HindsightConfig, transport: T) -> Self {
        Self { config, transport }
    }

    pub fn claim(
        store: &mut SqliteStore,
        binding: &MemoryBinding,
        now_ms: u64,
        lease_ms: u64,
    ) -> Result<Option<MemoryWork>, CommitError> {
        claim_memory_work(store, binding, now_ms, lease_ms)
    }

    pub fn dispatch(&self, work: MemoryWork) -> MemoryCompletion {
        let job = work.job;
        let bank = &job.provenance().scope;
        let result = match job.kind() {
            MemoryWorkKind::Submit => work
                .text
                .as_deref()
                .and_then(|text| {
                    self.config
                        .submit_retain(&self.transport, bank, text, job.provenance())
                        .ok()
                })
                .map_or(MemoryJobResult::Uncertain, |outcome| {
                    MemoryJobResult::Retain {
                        operation_ref: outcome.operation_id,
                        status: outcome.status,
                    }
                }),
            MemoryWorkKind::Poll => match job.operation_ref() {
                Some(id) => match self.config.poll_once(&self.transport, bank, id) {
                    Ok(status) => MemoryJobResult::Retain {
                        operation_ref: id.into(),
                        status,
                    },
                    Err(ProviderError::Unavailable) => MemoryJobResult::Retryable,
                    Err(_) => MemoryJobResult::Uncertain,
                },
                None => MemoryJobResult::Uncertain,
            },
            MemoryWorkKind::Delete => match self.config.delete_exact_document(
                &self.transport,
                bank,
                job.provenance(),
                job.previously_claimed(),
            ) {
                Ok(()) => MemoryJobResult::Deleted,
                Err(ProviderError::Unavailable) => MemoryJobResult::Retryable,
                Err(_) => MemoryJobResult::Uncertain,
            },
        };
        MemoryCompletion(job, result)
    }

    pub fn finish(
        store: &mut SqliteStore,
        completion: MemoryCompletion,
        now_ms: u64,
    ) -> Result<(), CommitError> {
        finish_memory_work(store, completion, now_ms)
    }

    pub fn sync_bank_policy(
        &self,
        store: &mut SqliteStore,
        binding: &MemoryBinding,
    ) -> Result<MemoryBinding, ProviderError> {
        store
            .validate_provider_binding(binding)
            .map_err(|_| ProviderError::ScopeDenied)?;
        let fingerprint = self
            .config
            .bank_policy_fingerprint(&self.transport, &binding.bank)?;
        store
            .adopt_memory_policy(binding, &fingerprint)
            .map_err(|_| ProviderError::Unavailable)
    }

    pub fn begin_model_refresh(
        &self,
        store: &mut SqliteStore,
        binding: &MemoryBinding,
        model: &str,
        start: u64,
        clock: impl Fn() -> u64,
    ) -> Result<String, ProviderError> {
        let claim =
            store
                .reserve_model_refresh(binding, model, start)
                .map_err(|error| match error {
                    CommitError::Busy => ProviderError::OperationFailed(
                        "refresh already pending or outside its budget".into(),
                    ),
                    _ => ProviderError::Unavailable,
                })?;
        let outcome =
            self.config
                .refresh_mental_model(&self.transport, claim.bank(), claim.model());
        store
            .record_model_submission(
                &claim,
                outcome.as_ref().ok().map(String::as_str),
                clock().max(start),
            )
            .map_err(|_| ProviderError::Ambiguous)?;
        outcome
    }

    pub fn poll_model_refresh(
        &self,
        store: &mut SqliteStore,
        binding: &MemoryBinding,
        model: &str,
        now: u64,
    ) -> Result<crate::storage::ModelRefreshState, ProviderError> {
        let operation = store
            .model_refresh_operation(binding, model)
            .map_err(|_| ProviderError::ScopeDenied)?
            .ok_or(ProviderError::InvalidRequest)?;
        let state = self
            .config
            .poll_once(&self.transport, &binding.bank, &operation)?;
        store
            .record_model_poll(binding, model, &operation, state, now)
            .map_err(|_| ProviderError::Unavailable)
    }

    pub fn kernel<'a>(&'a self, store: &'a SqliteStore) -> ScopedHindsight<'a, T> {
        ScopedHindsight {
            store,
            worker: self,
        }
    }
}

impl<T: ProviderTransport> MemoryKernel for HindsightWorker<T> {
    fn recall(
        &mut self,
        binding: &MemoryBinding,
        query: &str,
        budget: MemoryReadBudget,
    ) -> Result<Vec<RecalledEvidence>, ProviderError> {
        validate_budget(binding, budget)?;
        let recalled =
            self.config
                .recall_with_budget(&self.transport, &binding.bank, query, budget, None)?;
        Ok(limit_recalled_bytes(recalled, budget))
    }

    fn recall_bounded(
        &mut self,
        binding: &MemoryBinding,
        query: &str,
        budget: MemoryReadBudget,
        timeout: Duration,
    ) -> Result<Vec<RecalledEvidence>, ProviderError> {
        validate_budget(binding, budget)?;
        let recalled = self.config.recall_with_budget(
            &self.transport,
            &binding.bank,
            query,
            budget,
            Some(timeout),
        )?;
        Ok(limit_recalled_bytes(recalled, budget))
    }

    fn reflect(
        &mut self,
        binding: &MemoryBinding,
        query: &str,
        budget: MemoryReadBudget,
    ) -> Result<ReflectionProposal, ProviderError> {
        validate_budget(binding, budget)?;
        let (text, facts) =
            self.config
                .reflect_with_transport(&self.transport, &binding.bank, query)?;
        if facts.len() > budget.max_items
            || facts.iter().fold(text.len(), |bytes, fact| {
                bytes.saturating_add(fact.text.len())
            }) > budget.max_bytes
        {
            return Err(ProviderError::InvalidRequest);
        }
        Ok(ReflectionProposal {
            text,
            evidence: facts.into_iter().map(|fact| fact.provenance).collect(),
            bank_revision: binding.revision,
        })
    }
}

fn limit_recalled_bytes(
    recalled: Vec<RecalledEvidence>,
    budget: MemoryReadBudget,
) -> Vec<RecalledEvidence> {
    let mut remaining = budget.max_bytes;
    recalled
        .into_iter()
        .filter(|item| {
            let size = item
                .text
                .len()
                .saturating_add(item.provenance.source_id.len());
            let Some(next) = remaining.checked_sub(size) else {
                return false;
            };
            remaining = next;
            true
        })
        .collect()
}

pub struct ScopedHindsight<'a, T> {
    store: &'a SqliteStore,
    worker: &'a HindsightWorker<T>,
}

impl<T: ProviderTransport> ScopedHindsight<'_, T> {
    pub fn read_mental_model(
        &self,
        binding: &MemoryBinding,
        model: &str,
        budget: MemoryReadBudget,
    ) -> Result<ReflectionProposal, ProviderError> {
        validate_read(self.store, binding, budget)?;
        self.store
            .validate_model_readback(binding, model)
            .map_err(|_| ProviderError::Unavailable)?;
        let (text, facts) = self.worker.config.read_mental_model(
            &self.worker.transport,
            &binding.bank,
            model,
            budget,
        )?;
        self.check_reflection(binding, budget, text, facts)
    }

    fn check_recall(
        &self,
        binding: &MemoryBinding,
        budget: MemoryReadBudget,
        recalled: Vec<RecalledEvidence>,
    ) -> Result<Vec<RecalledEvidence>, ProviderError> {
        let mut remaining = budget.max_bytes;
        let mut result = Vec::new();
        let mut seen = HashSet::new();
        for item in recalled {
            let source = &item.provenance;
            if !self
                .store
                .memory_evidence_current(binding, source)
                .map_err(|_| ProviderError::Unavailable)?
            {
                continue;
            }
            let size = item.text.len().saturating_add(source.source_id.len());
            if size > remaining
                || !seen.insert((
                    source.source_id.clone(),
                    source.source_revision,
                    source.deletion_generation,
                ))
            {
                continue;
            }
            remaining -= size;
            result.push(item);
        }
        Ok(result)
    }

    fn check_reflection(
        &self,
        binding: &MemoryBinding,
        budget: MemoryReadBudget,
        text: String,
        facts: Vec<aelia_domain::ReflectedEvidence>,
    ) -> Result<ReflectionProposal, ProviderError> {
        if facts.len() > budget.max_items
            || facts.iter().fold(text.len(), |bytes, fact| {
                bytes.saturating_add(fact.text.len())
            }) > budget.max_bytes
        {
            return Err(ProviderError::InvalidRequest);
        }
        let mut seen = HashSet::new();
        let mut evidence = Vec::new();
        for fact in facts {
            if !self
                .store
                .memory_evidence_current(binding, &fact.provenance)
                .map_err(|_| ProviderError::Unavailable)?
            {
                return Err(ProviderError::ProvenanceMissing);
            }
            let source = &fact.provenance;
            if seen.insert((
                source.source_id.clone(),
                source.source_revision,
                source.deletion_generation,
            )) {
                evidence.push(fact.provenance);
            }
        }
        if evidence.is_empty() {
            return Err(ProviderError::ProvenanceMissing);
        }
        Ok(ReflectionProposal {
            text,
            evidence,
            bank_revision: binding.revision,
        })
    }
}

impl<T: ProviderTransport> MemoryKernel for ScopedHindsight<'_, T> {
    fn recall(
        &mut self,
        binding: &MemoryBinding,
        query: &str,
        budget: MemoryReadBudget,
    ) -> Result<Vec<RecalledEvidence>, ProviderError> {
        validate_read(self.store, binding, budget)?;
        let recalled = self.worker.config.recall_with_budget(
            &self.worker.transport,
            &binding.bank,
            query,
            budget,
            None,
        )?;
        self.check_recall(binding, budget, recalled)
    }

    fn recall_bounded(
        &mut self,
        binding: &MemoryBinding,
        query: &str,
        budget: MemoryReadBudget,
        timeout: Duration,
    ) -> Result<Vec<RecalledEvidence>, ProviderError> {
        validate_read(self.store, binding, budget)?;
        let recalled = self.worker.config.recall_with_budget(
            &self.worker.transport,
            &binding.bank,
            query,
            budget,
            Some(timeout),
        )?;
        self.check_recall(binding, budget, recalled)
    }

    fn reflect(
        &mut self,
        binding: &MemoryBinding,
        query: &str,
        budget: MemoryReadBudget,
    ) -> Result<ReflectionProposal, ProviderError> {
        validate_read(self.store, binding, budget)?;
        let (text, facts) = self.worker.config.reflect_with_transport(
            &self.worker.transport,
            &binding.bank,
            query,
        )?;
        self.check_reflection(binding, budget, text, facts)
    }
}

fn validate_read(
    store: &SqliteStore,
    binding: &MemoryBinding,
    budget: MemoryReadBudget,
) -> Result<(), ProviderError> {
    validate_budget(binding, budget)?;
    store
        .validate_provider_binding(binding)
        .map_err(|_| ProviderError::ScopeDenied)
}

fn validate_budget(binding: &MemoryBinding, budget: MemoryReadBudget) -> Result<(), ProviderError> {
    if !binding.is_valid() || !budget.is_valid() {
        return Err(ProviderError::InvalidRequest);
    }
    Ok(())
}
