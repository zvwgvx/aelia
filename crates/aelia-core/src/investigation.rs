//! Local read-only fixture interface. External adapters must independently
//! enforce scope, timeout and response bounds before acquiring evidence.
use crate::context::{Evidence, Scope};
use std::collections::HashSet;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Budget {
    pub steps: u16,
    pub evidence_bytes: usize,
}

pub struct InvestigationRequest<'a> {
    pub scope: Scope,
    pub query: &'a str,
    pub budget: Budget,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemoryError {
    Unavailable,
}

pub trait MemoryRead {
    fn recall(
        &mut self,
        scope: &Scope,
        query: &str,
        seen: &[(&str, u64)],
    ) -> Result<Vec<Evidence>, MemoryError>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InvestigationStop {
    NoGain,
    Cancelled,
    StepBudget,
    EvidenceBudget,
    Unavailable,
    InvalidRequest,
}

pub struct InvestigationResult {
    pub evidence: Vec<Evidence>,
    pub stop: InvestigationStop,
}

pub fn investigate(
    memory: &mut impl MemoryRead,
    request: InvestigationRequest<'_>,
    mut authorized: impl FnMut() -> bool,
) -> InvestigationResult {
    let mut selected: Vec<Evidence> = Vec::new();
    let mut remaining = request.budget.evidence_bytes;
    if request.query.is_empty() || request.query.len() > 4_096 {
        return InvestigationResult {
            evidence: selected,
            stop: InvestigationStop::InvalidRequest,
        };
    }
    let stop = 'search: {
        for _ in 0..request.budget.steps.min(32) {
            if !authorized() {
                selected.clear();
                break 'search InvestigationStop::Cancelled;
            }
            if remaining == 0 {
                break 'search InvestigationStop::EvidenceBudget;
            }
            let seen: Vec<_> = selected.iter().map(Evidence::source).collect();
            let batch = memory.recall(&request.scope, request.query, &seen);
            if !authorized() {
                selected.clear();
                break 'search InvestigationStop::Cancelled;
            }
            let Ok(batch) = batch else {
                break 'search InvestigationStop::Unavailable;
            };
            let len = selected.len();
            let mut seen: HashSet<(String, u64)> = seen
                .into_iter()
                .map(|(id, revision)| (id.to_owned(), revision))
                .collect();
            for item in batch
                .into_iter()
                .filter(|item| item.belongs_to(&request.scope))
            {
                let (id, revision) = item.source();
                if !seen.insert((id.to_owned(), revision)) {
                    continue;
                }
                let size = id.len().saturating_add(item.text().len()).max(1);
                if size > remaining {
                    break 'search InvestigationStop::EvidenceBudget;
                }
                remaining -= size;
                selected.push(item);
            }
            if selected.len() == len {
                break 'search InvestigationStop::NoGain;
            }
        }
        InvestigationStop::StepBudget
    };
    InvestigationResult {
        evidence: selected,
        stop,
    }
}
