use aelia_domain::{
    MemoryBinding, MemoryReadBudget, ProviderError, RecalledEvidence, ReflectionProposal,
};
use std::time::Duration;

pub trait MemoryKernel {
    fn recall(
        &mut self,
        binding: &MemoryBinding,
        query: &str,
        budget: MemoryReadBudget,
    ) -> Result<Vec<RecalledEvidence>, ProviderError>;
    fn recall_bounded(
        &mut self,
        _binding: &MemoryBinding,
        _query: &str,
        _budget: MemoryReadBudget,
        _timeout: Duration,
    ) -> Result<Vec<RecalledEvidence>, ProviderError> {
        Err(ProviderError::Disabled)
    }
    fn reflect(
        &mut self,
        binding: &MemoryBinding,
        query: &str,
        budget: MemoryReadBudget,
    ) -> Result<ReflectionProposal, ProviderError>;
}
