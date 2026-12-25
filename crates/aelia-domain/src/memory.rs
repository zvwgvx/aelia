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

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Provenance {
    pub source_id: String,
    pub source_revision: u64,
    pub deletion_generation: u64,
    pub scope: String,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemorySourceTime {
    pub occurred_at_ms: Option<u64>,
    pub observed_at_ms: Option<u64>,
    pub recorded_at_ms: Option<u64>,
}

impl MemorySourceTime {
    pub fn render(self) -> Option<String> {
        if self == Self::default() {
            return None;
        }
        let value = |time: Option<u64>| time.map_or_else(|| "unknown".into(), |ms| ms.to_string());
        Some(format!(
            "Canonical source times (Unix ms UTC, not index times): occurred_at={}, observed_at={}, recorded_at={}. These date the source event, not every claim it contains.\n",
            value(self.occurred_at_ms),
            value(self.observed_at_ms),
            value(self.recorded_at_ms),
        ))
    }
}

pub struct CurrentMemorySource {
    pub approved_text: String,
    pub time: MemorySourceTime,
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

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MemoryBinding {
    pub bank: String,
    pub conversation: Option<crate::ConversationScope>,
    pub revision: u64,
}

impl MemoryBinding {
    pub fn is_valid(&self) -> bool {
        crate::valid_perception_id(&self.bank)
            && self.revision > 0
            && self
                .conversation
                .as_ref()
                .is_none_or(crate::ConversationScope::is_valid)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemoryReadBudget {
    pub max_items: usize,
    pub max_bytes: usize,
    pub max_recall_tokens: u32,
}

impl MemoryReadBudget {
    pub const MAX_ITEMS: usize = 64;
    pub const MAX_BYTES: usize = 256 * 1024;
    pub const RECALL: Self = Self {
        max_items: Self::MAX_ITEMS,
        max_bytes: 128 * 1024,
        max_recall_tokens: 8_192,
    };
    pub const EXTENDED: Self = Self {
        max_items: Self::MAX_ITEMS,
        max_bytes: Self::MAX_BYTES,
        max_recall_tokens: 16_384,
    };

    pub const fn is_valid(self) -> bool {
        self.max_items > 0
            && self.max_items <= Self::MAX_ITEMS
            && self.max_bytes > 0
            && self.max_bytes <= Self::MAX_BYTES
            && self.max_recall_tokens > 0
            && self.max_recall_tokens <= Self::EXTENDED.max_recall_tokens
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct ReflectionProposal {
    pub bank_revision: u64,
    pub text: String,
    pub evidence: Vec<Provenance>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BeliefStatus {
    Adopted,
    Contested,
    Retracted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BeliefReason {
    Legacy,
    Reflection,
    Reviewed,
    ContradictoryReports,
    Withdrawn,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BeliefValidity {
    pub valid_from_ms: Option<u64>,
    pub valid_to_ms: Option<u64>,
}

impl BeliefValidity {
    pub fn excludes(self, time_ms: u64) -> bool {
        self.valid_from_ms.is_some_and(|from| time_ms < from)
            || self.valid_to_ms.is_some_and(|to| time_ms >= to)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BeliefReview {
    pub reason: BeliefReason,
    pub reviewed_at_ms: Option<u64>,
    #[serde(flatten)]
    pub validity: BeliefValidity,
    pub confidence: BeliefConfidence,
    pub confidence_method: Option<BeliefConfidenceMethod>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BeliefConfidence {
    Unknown,
    Provisional,
    Disputed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum BeliefConfidenceMethod {
    #[serde(rename = "evidence-review-v1")]
    EvidenceReviewV1,
}

#[derive(Clone, PartialEq, Eq, serde::Serialize)]
pub struct RecalledBeliefReview {
    pub belief_id: String,
    pub revision: u64,
    pub status: BeliefStatus,
    pub outside_validity_window: bool,
    pub review: BeliefReview,
    pub supporting: Vec<Provenance>,
    pub contradicting: Vec<Provenance>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BeliefUpdate {
    Adopt {
        proposition: String,
        supporting: Vec<Provenance>,
        validity: BeliefValidity,
    },
    Contest {
        contradicting: Vec<Provenance>,
    },
    Retract,
}
