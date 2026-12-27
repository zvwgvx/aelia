use crate::lifecycle::LifecycleState;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RuntimeStatus {
    pub lifecycle: LifecycleState,
    pub local_admission: bool,
    pub reasoning_admission: bool,
    pub canonical: Option<CanonicalMetrics>,
    pub storage: Option<StorageMetrics>,
    pub engine_usage: Option<EngineUsageMetrics>,
    pub memory: Option<MemoryDiagnostics>,
    pub cognition: Option<CognitionMetrics>,
    pub last_decision: Option<DecisionMetrics>,
    pub goal_review_due: Option<bool>,
    pub queued_platform_bytes: usize,
    pub platform_terminal: u64,
    pub platform_refused: u64,
    pub local_accepted: u64,
    pub local_refused: u64,
    pub replies_inflight: usize,
    pub reply_failures: u64,
    pub engine_inflight: bool,
    pub engine_active_task: Option<aelia_domain::TaskId>,
    pub memory_inflight: bool,
    pub memory_settled: u64,
    pub memory_errors: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct CognitionMetrics {
    pub valence: f32,
    pub arousal: f32,
    pub focus_salience: Option<f32>,
    pub tracked_topics: usize,
    pub scheduler: aelia_domain::SchedulerState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecisionMetrics {
    pub event_sequence: u64,
    pub outcome: aelia_domain::DecisionOutcome,
    pub reason: aelia_domain::DecisionReason,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CanonicalMetrics {
    pub sequence: u64,
    pub state_revision: u64,
    pub identity_revision: u64,
    pub pending_jobs: u64,
    pub leased_jobs: u64,
    pub uncertain_jobs: u64,
    pub dead_letter_jobs: u64,
    pub uncertain_deliveries: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageMetrics {
    pub records: u64,
    pub bytes: u64,
    pub free_bytes: Option<u64>,
    pub throttled: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EngineUsageMetrics {
    pub engine_attempts: u64,
    pub unknown_usage_attempts: u64,
    pub known_tokens: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MemoryDiagnostics {
    pub queued_retains: u64,
    pub leased_retains: u64,
    pub retrying_retains: u64,
    pub oldest_active_retain_age_ms: Option<u64>,
    pub delete_backlog: u64,
    pub uncertain_jobs: u64,
    pub dead_letter_jobs: u64,
    pub current_projections: u64,
    pub latest_current_source_sequence: Option<u64>,
    pub last_current_index_observation_age_ms: Option<u64>,
    pub last_current_retain_settlement_lag_ms: Option<u64>,
    pub projections_quarantined: bool,
}

pub mod telemetry;
