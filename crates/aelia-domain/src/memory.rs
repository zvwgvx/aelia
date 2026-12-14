#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemoryOperationStatus {
    Pending,
    Processing,
    Completed,
    Failed,
    Cancelled,
    NotFound,
}

impl MemoryOperationStatus {
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "pending" => Self::Pending,
            "processing" => Self::Processing,
            "completed" => Self::Completed,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            "not_found" => Self::NotFound,
            _ => return None,
        })
    }
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Cancelled | Self::NotFound
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Provenance {
    pub source_id: String,
    pub source_revision: u64,
    pub deletion_generation: u64,
    pub scope: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecalledEvidence {
    pub bank_id: String,
    pub text: String,
    pub provenance: Provenance,
    pub provider_id: Option<String>,
}

/// Evidence behind one reflected answer. Every fact must carry lineage
/// (`id` and/or `document_id`) plus full provenance metadata; a fact
/// without it can never back a reflected conclusion.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReflectedEvidence {
    pub bank_id: String,
    pub text: String,
    pub provenance: Provenance,
    pub provider_id: Option<String>,
    pub document_id: Option<String>,
}

/// Outcome of one memory operation, correlated to the client-supplied
/// `operation_id` and the retained `document_id` (revision + deletion
/// generation). Non-terminal states are reported, never folded into an
/// error: deadline exhaustion preserves `Pending`/`Processing` so the
/// caller can resume polling the same operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryOperationOutcome {
    pub operation_id: String,
    pub document_id: String,
    pub status: MemoryOperationStatus,
}
