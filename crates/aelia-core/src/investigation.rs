use aelia_domain::{MemoryBinding, MemoryReadBudget, ProviderError, RecalledEvidence};
use std::collections::HashSet;

pub struct InvestigationPlan<'a> {
    pub initial_query: &'a str,
    pub gap_queries: &'a [&'a str],
    pub counterevidence_query: &'a str,
    pub evidence_budget: MemoryReadBudget,
    pub max_wall_ms: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InvestigationProbe {
    Initial,
    Gap,
    Counterevidence,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InvestigationStop {
    NoGain,
    PlanComplete,
}

#[derive(Debug, Eq, PartialEq)]
pub enum InvestigationError {
    Provider(ProviderError),
    Deadline,
}

impl From<ProviderError> for InvestigationError {
    fn from(error: ProviderError) -> Self {
        Self::Provider(error)
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct InvestigationStep<'a> {
    pub probe: InvestigationProbe,
    pub query: &'a str,
    pub new_sources: usize,
}

#[derive(Debug, Eq, PartialEq)]
pub struct InvestigationReport<'a> {
    pub binding: MemoryBinding,
    pub evidence: Vec<RecalledEvidence>,
    pub steps: Vec<InvestigationStep<'a>>,
    pub stop: InvestigationStop,
}

pub fn investigate<'a>(
    binding: &MemoryBinding,
    plan: InvestigationPlan<'a>,
    mut read: impl FnMut(&'a str, MemoryReadBudget) -> Result<Vec<RecalledEvidence>, InvestigationError>,
) -> Result<InvestigationReport<'a>, InvestigationError> {
    if !binding.is_valid() || plan.gap_queries.len() > 2 || plan.max_wall_ms == 0 {
        return Err(ProviderError::InvalidRequest.into());
    }
    let count = plan.gap_queries.len() + 2;
    let mut remaining = plan.evidence_budget;
    if !remaining.is_valid()
        || remaining.max_items < count
        || remaining.max_bytes < count
        || remaining.max_recall_tokens < count as u32
    {
        return Err(ProviderError::InvalidRequest.into());
    }
    let probes = || {
        std::iter::once((InvestigationProbe::Initial, plan.initial_query))
            .chain(
                plan.gap_queries
                    .iter()
                    .map(|&q| (InvestigationProbe::Gap, q)),
            )
            .chain(std::iter::once((
                InvestigationProbe::Counterevidence,
                plan.counterevidence_query,
            )))
    };
    let mut queries = HashSet::with_capacity(count);
    for (_, query) in probes() {
        if query.len() > 4_096 || query.trim().is_empty() || !queries.insert(query.trim()) {
            return Err(ProviderError::InvalidRequest.into());
        }
    }

    let mut report = InvestigationReport {
        binding: binding.clone(),
        evidence: Vec::new(),
        steps: Vec::with_capacity(count),
        stop: InvestigationStop::NoGain,
    };
    let mut seen = HashSet::new();
    for (index, (probe, query)) in probes().enumerate() {
        let remaining_steps = count - index;
        let limit = MemoryReadBudget {
            max_items: remaining.max_items / remaining_steps,
            max_bytes: remaining.max_bytes / remaining_steps,
            max_recall_tokens: remaining.max_recall_tokens / remaining_steps as u32,
        };
        remaining.max_recall_tokens -= limit.max_recall_tokens;
        let mut bytes = limit.max_bytes;
        let before = report.evidence.len();
        for item in read(query, limit)?.into_iter().take(limit.max_items) {
            let source = &item.provenance;
            let size = source.source_id.len().saturating_add(item.text.len());
            if item.bank_id != binding.bank
                || source.scope != binding.bank
                || source.source_id.is_empty()
                || source.source_revision == 0
                || item.text.trim().is_empty()
                || size > bytes
                || !seen.insert((source.source_id.clone(), source.source_revision))
            {
                continue;
            }
            bytes -= size;
            remaining.max_items -= 1;
            remaining.max_bytes -= size;
            report.evidence.push(item);
        }
        let new_sources = report.evidence.len() - before;
        if probe != InvestigationProbe::Initial && new_sources != 0 {
            report.stop = InvestigationStop::PlanComplete;
        }
        report.steps.push(InvestigationStep {
            probe,
            query,
            new_sources,
        });
    }
    Ok(report)
}
