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
