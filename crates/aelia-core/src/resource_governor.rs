use aelia_domain::ExecutionBudget;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkClass {
    Control,
    Observation,
    Foreground(ExecutionBudget),
    Background(ExecutionBudget),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResourceDecision {
    Admit,
    Backpressure,
    DependencyUnavailable,
    InvalidBudget,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ResourceUsage {
    pub queued: u64,
    pub running: u64,
    pub waiting_delivery: u64,
    pub outstanding_jobs: u64,
    pub store_ready: bool,
    pub engine_ready: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResourceGovernor {
    pub max_queued: u64,
    pub max_waiting_delivery: u64,
    pub outbox_high_water: u64,
    pub max_output_tokens: u32,
    pub max_wall_ms: u64,
}

impl Default for ResourceGovernor {
    fn default() -> Self {
        Self {
            max_queued: 32,
            max_waiting_delivery: 32,
            outbox_high_water: 256,
            max_output_tokens: 32_768,
            max_wall_ms: 300_000,
        }
    }
}

impl ResourceGovernor {
    pub fn decide(&self, usage: ResourceUsage, class: WorkClass) -> ResourceDecision {
        use ResourceDecision::*;
        if class == WorkClass::Control {
            return Admit;
        }
        if !usage.store_ready {
            return DependencyUnavailable;
        }
        if usage.outstanding_jobs >= self.outbox_high_water
            || usage.waiting_delivery >= self.max_waiting_delivery
        {
            return Backpressure;
        }
        let budget = match class {
            WorkClass::Control | WorkClass::Observation => return Admit,
            WorkClass::Foreground(budget) | WorkClass::Background(budget) => budget,
        };
        if !budget.allows(budget.max_wall_ms)
            || budget.max_wall_ms > self.max_wall_ms
            || budget.max_output_tokens > self.max_output_tokens
        {
            return InvalidBudget;
        }
        if budget.requires_engine && !usage.engine_ready {
            return DependencyUnavailable;
        }
        if usage.queued >= self.max_queued
            || matches!(class, WorkClass::Background(_)) && usage.running > 0
        {
            return Backpressure;
        }
        Admit
    }
}
