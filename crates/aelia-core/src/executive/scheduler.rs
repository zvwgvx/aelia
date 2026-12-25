#![forbid(unsafe_code)]

//! Bounded intention formation (Task 7 + the pre-existing timer slice).
//!
//! Two layers live here:
//! - [`Scheduler`] (pre-existing): timer-only, budget-counted selection of
//!   local work opportunities. Intent is not a grant and performs no side
//!   effect.
//! - [`CognitiveScheduler`] (Task 7): forms [`IntentionCandidate`]s from
//!   deterministic dynamics against adopted `CognitiveState`. It reads
//!   **no grants** — permission is admission's job, checked later by the
//!   Executive/gateway. Its signature has no grant parameter by design.
//!
//! Own output never forms an intention. Cooldown, quota and depth live
//! in the adopted `SchedulerState`, so they survive restart and a stale
//! scheduler decision cannot leak past the kernel.
//!
//! Freeze-audit fixes:
//! - quota is a *windowed* allowance (`quota_window_ms` in config):
//!   once the window anchored at the first formation expires, quota
//!   refills to the declared value and chain depth resets — quota is
//!   no longer a one-shot lifetime budget;
//! - chain depth is cap-checked against `scheduler_max_depth`;
//! - the candidate's expiry propagates to the adoption proposal, so an
//!   expired candidate cannot be adopted late;
//! - all durations are milliseconds, matching the ms-epoch clock.
//! - formation requires the matched topic's post-raise salience to
//!   meet the declared engagement threshold (attention actually gates
//!   intention formation, not just rationale text).

use crate::cognition::{CognitiveDynamics, ObservationInput};
use aelia_domain::{
    CognitionConfig, CognitiveState, IntentionCandidate, ProposalOrigin, SchedulerState,
    StateProposal,
};

/// Bounded, local timer selection. Intent is not a grant and does not perform
/// any side effect. In this slice there is no self-triggering work loop.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Trigger {
    Timer,
    OwnOutput,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Opportunity {
    ReviewPendingGoals,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Intention {
    opportunity: Opportunity,
}

impl Intention {
    pub fn opportunity(&self) -> Opportunity {
        self.opportunity
    }
}

pub struct Scheduler {
    /// Cooldown in the caller's clock units (ms epoch; see module docs).
    cooldown: u64,
    remaining: u16,
    last: Option<u64>,
}

impl Scheduler {
    pub fn new(cooldown: u64, remaining: u16) -> Self {
        Self {
            cooldown: cooldown.max(1),
            remaining,
            last: None,
        }
    }

    pub fn choose(
        &mut self,
        trigger: Trigger,
        opportunity: Opportunity,
        now: u64,
    ) -> Option<Intention> {
        if trigger != Trigger::Timer || self.remaining == 0 {
            return None;
        }
        // Backwards clock: `saturating_sub` yields 0 < cooldown, which
        // would block until the wall clock re-passes `last`. Treat a
        // backwards step as cooldown-satisfied and re-anchor, so a
        // clock correction never wedges the scheduler forever.
        if let Some(last) = self.last
            && now >= last
            && now - last < self.cooldown
        {
            return None;
        }
        self.last = Some(now);
        self.remaining -= 1;
        Some(Intention { opportunity })
    }
}

/// Deterministic intention formation over adopted cognitive state.
///
/// `form_intention` returns the candidate **and** the scheduler-state
/// proposal to adopt it (last-formed time, remaining quota, depth). The
/// caller adopts the proposal through the StateKernel; the candidate on
/// its own changes nothing. Permission is never consulted here.
#[derive(Clone, Debug)]
pub struct CognitiveScheduler {
    dynamics: CognitiveDynamics,
}

impl CognitiveScheduler {
    pub fn new(config: CognitionConfig) -> Self {
        Self {
            dynamics: CognitiveDynamics::new(config),
        }
    }

    /// Form an intention for an addressed, interest-matching observation.
    ///
    /// Returns `None` when: the input is own output or not addressed; no
    /// declared interest matches; the matched topic's post-raise
    /// salience is below the declared engagement threshold; the chain
    /// depth has reached the declared cap; the scheduler is inside its
    /// cooldown; or the windowed quota is exhausted. The returned
    /// proposal carries the updated scheduler bookkeeping (and the
    /// attention raise) for kernel adoption — adopting it is what makes
    /// the cooldown/quota durable — and its `expires_at` mirrors the
    /// candidate's, so adoption cannot outlive the candidate.
    pub fn form_intention(
        &self,
        current: &CognitiveState,
        input: &ObservationInput,
        now: u64,
    ) -> Option<(IntentionCandidate, StateProposal)> {
        if input.own_output || !input.addressed {
            return None;
        }
        let interest = self.dynamics.match_interest(&input.text)?;
        let cfg = self.dynamics.config();
        let next_scheduler = self.formation_state(current.scheduler, now)?;

        // Attention gate: the matched topic must actually clear the
        // declared engagement threshold after the dynamics raise.
        let (effect, mut proposal) = self.dynamics.observe_effect(current, input, now);
        if effect.matched_topic.as_ref() != Some(&interest.topic)
            || effect.matched_salience < cfg.engagement_salience_threshold
        {
            return None;
        }

        let expires_at = now.saturating_add(cfg.intention_ttl_ms.max(1));
        let candidate = IntentionCandidate {
            reason: format!("interest:{}", interest.topic),
            evidence_refs: input.evidence_refs.clone(),
            expires_at,
            cooldown_until: now.saturating_add(cfg.scheduler_cooldown_ms.max(1)),
            depth: next_scheduler.depth - 1,
            goal_ref: None,
        };

        proposal.origin = ProposalOrigin::Intention;
        proposal.expires_at = Some(expires_at);
        proposal.after.scheduler = next_scheduler;
        Some((candidate, proposal))
    }

    fn formation_state(&self, scheduler_state: SchedulerState, now: u64) -> Option<SchedulerState> {
        crate::state::kernel::next_formation(scheduler_state, now, self.dynamics.config())
    }

    pub fn may_form(&self, current: &CognitiveState, now: u64) -> bool {
        self.formation_state(current.scheduler, now).is_some()
    }

    pub fn follow_up_proposal(
        &self,
        current: &CognitiveState,
        observation: Option<&StateProposal>,
        evidence: &str,
        now: u64,
    ) -> Option<StateProposal> {
        let mut proposal = match observation {
            Some(proposal)
                if matches!(
                    proposal.origin,
                    ProposalOrigin::SemanticAttention | ProposalOrigin::SemanticAffect
                ) =>
            {
                proposal.clone()
            }
            None => {
                let mut proposal = self.dynamics.decay(current, now);
                proposal.evidence_refs = vec![evidence.into()];
                proposal
            }
            _ => return None,
        };
        proposal.after.scheduler = self.formation_state(current.scheduler, now)?;
        proposal.origin = ProposalOrigin::SemanticIntention;
        proposal.expires_at = Some(now.checked_add(self.config().intention_ttl_ms.max(1))?);
        Some(proposal)
    }

    pub fn review_pending_goals(
        &self,
        current: &CognitiveState,
        goal: &str,
        now: u64,
    ) -> Option<(IntentionCandidate, StateProposal)> {
        let after = self.formation_state(current.scheduler, now)?;
        let evidence = vec![format!("goal:{goal}")];
        let expires_at = now.saturating_add(self.config().intention_ttl_ms.max(1));
        let mut state = current.clone();
        state.scheduler = after;
        state.updated_at = now;
        let mut proposal = StateProposal::new(
            ProposalOrigin::Intention,
            current.revision,
            evidence.clone(),
            now,
            state,
        );
        proposal.expires_at = Some(expires_at);
        Some((
            IntentionCandidate {
                reason: "review_pending_goals".into(),
                evidence_refs: evidence,
                expires_at,
                cooldown_until: now.saturating_add(self.config().scheduler_cooldown_ms.max(1)),
                depth: after.depth - 1,
                goal_ref: Some(goal.to_owned()),
            },
            proposal,
        ))
    }

    pub fn config(&self) -> &CognitionConfig {
        self.dynamics.config()
    }
}
