#![forbid(unsafe_code)]

//! StateKernel-min: the sole writer of adopted runtime cognitive state
//! (Task 7). Dynamics (`cognition.rs`) only *propose*; this kernel adopts
//! a proposal iff its `expected_revision` is still the current revision,
//! it is unexpired at the commit clock, and it passes authoritative
//! boundary validation (ranges, focus rule, scheduler bounds, monotonic
//! clocks, per-origin mutation rights, evidence presence) — in one
//! transaction, or rejects it untouched.
//!
//! Two seams, mirroring the existing storage split:
//! - [`StateStore`] is the storage port. `aelia-infra` implements it over
//!   SQLite (`storage/state.rs`, migration 0008): read the adopted row,
//!   or compare-and-swap `revision` + journal event + head-sequence bump
//!   atomically. `canonical_head.state_revision` is the same counter as
//!   the cognitive revision (legacy `SetState` writes advance both), so
//!   there is one revision space, never two.
//! - [`StateKernel`] wraps a `StateStore` with the pure adoption rule and
//!   the error taxonomy. Tests use an in-memory store; production uses
//!   the SQLite one. The kernel never touches identity revision — affect
//!   and attention proposals cannot revise identity by construction.
//!
//! Reads are fallible: a missing/corrupt adopted row surfaces
//! [`StateKernelError::Unavailable`], never a fabricated healthy default
//! and never a fabricated identity revision.
//!
//! Adoption rules:
//! - stale `expected_revision` → `StaleRevision { actual }`, no mutation;
//! - expired at `commit_now` (`expires_at <= commit_now`) → `Expired`,
//!   no mutation. Expiry is judged against the explicit commit/evaluation
//!   clock passed to `apply`, never the proposal's own `at`;
//! - proposal fails boundary validation → `InvalidProposal`, no mutation;
//! - otherwise the adopted revision becomes `expected + 1`, the journal
//!   event lands in the same transaction with
//!   `base_state_revision = expected` and `state_revision = expected + 1`,
//!   and `Some(outcome)` reports the new revision + sequence. Identity
//!   revision is never written here.

use aelia_domain::{
    AttentionScope, CognitionConfig, CognitiveState, ProposalOrigin, SchedulerState, StateProposal,
};
use std::cell::RefCell;

/// Storage port for adopted cognitive state. Implementations must make
/// `adopt` atomic (single transaction / single lock): compare-and-swap on
/// revision, write the adopted row, append the journal event, bump the
/// canonical sequence — all or nothing.
pub trait StateStore {
    /// Currently adopted snapshot. `Err(Unavailable)` when the row is
    /// missing or corrupt — implementations must never substitute a
    /// default snapshot or a fabricated revision.
    fn current_state(&self) -> Result<CognitiveState, StateKernelError>;

    /// Attempt to adopt `after` (already revision-stamped by the kernel)
    /// iff the stored revision still equals `expected_revision`. Returns
    /// `Ok(Some(sequence))` with the journal sequence assigned at commit
    /// when adopted, `Ok(None)` when the stored revision moved (the
    /// kernel turns that into `StaleRevision` with the fresh actual).
    /// Partial writes are forbidden: `None` means the store changed
    /// nothing.
    fn adopt(&mut self, adoption: ValidatedAdoption<'_>) -> Result<Option<u64>, StateKernelError>;

    /// Current identity revision (read-only here; the kernel never writes
    /// it). Used by the executive view, not by adoption. `Err(Unavailable)`
    /// when the head row cannot be read — never a fabricated `1`.
    fn identity_revision(&self) -> Result<u64, StateKernelError> {
        Err(StateKernelError::Unavailable)
    }
}

pub struct ValidatedAdoption<'a> {
    base: CognitiveState,
    after: CognitiveState,
    proposal: &'a StateProposal,
    commit_now: u64,
}

impl<'a> ValidatedAdoption<'a> {
    fn validate(
        current: &CognitiveState,
        proposal: &'a StateProposal,
        commit_now: u64,
        config: &CognitionConfig,
    ) -> Result<Self, StateKernelError> {
        let after = StateKernel::project(current, proposal, commit_now, config)?;
        Ok(Self {
            base: current.clone(),
            after,
            proposal,
            commit_now,
        })
    }

    pub fn base(&self) -> &CognitiveState {
        &self.base
    }
    pub fn after(&self) -> &CognitiveState {
        &self.after
    }
    pub fn proposal(&self) -> &StateProposal {
        self.proposal
    }
    pub fn commit_now(&self) -> u64 {
        self.commit_now
    }
}

/// Result of a successful adoption.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ApplyOutcome {
    /// Revision the snapshot was adopted at (`expected + 1`).
    pub revision: u64,
    /// Canonical journal sequence of the adoption event (0 for in-memory).
    pub sequence: u64,
}

/// Ways adoption can fail. Every variant is a no-mutation outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StateKernelError {
    /// Proposal was computed against an older revision; nothing changed.
    StaleRevision {
        actual: u64,
    },
    /// Proposal expiry has passed at the commit clock; nothing changed.
    Expired,
    /// Proposal failed authoritative boundary validation; nothing changed.
    InvalidProposal,
    Busy,
    /// Storage unavailable; nothing was committed.
    Unavailable,
}

impl std::fmt::Display for StateKernelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StaleRevision { actual } => {
                write!(f, "stale state proposal; current revision is {actual}")
            }
            Self::Expired => write!(f, "state proposal has expired"),
            Self::InvalidProposal => write!(f, "state proposal is invalid"),
            Self::Busy => write!(f, "state adoption is retryable"),
            Self::Unavailable => write!(f, "state store unavailable"),
        }
    }
}

impl std::error::Error for StateKernelError {}

/// Sole-writer gate for adopted cognitive state. Wraps either an owned
/// store or a borrowed one, so the controller can hold the kernel over
/// its canonical store without a second connection.
pub struct StateKernel<'a> {
    store: StateStoreRef<'a>,
    config: CognitionConfig,
}

enum StateStoreRef<'a> {
    Owned(Box<dyn StateStore + 'a>),
    Borrowed(&'a mut dyn StateStore),
}

impl<'a> StateKernel<'a> {
    /// Kernel over an owned store (e.g. the in-memory test store, or a
    /// future async store). The SQLite store is used via [`Self::new`].
    pub fn owned<S: StateStore + 'a>(store: S, config: CognitionConfig) -> Self {
        Self {
            store: StateStoreRef::Owned(Box::new(store)),
            config,
        }
    }

    /// Kernel borrowing a store (the SQLite `SqliteStore` in production).
    pub fn new<S: StateStore + 'a>(store: &'a mut S, config: CognitionConfig) -> Self {
        Self {
            store: StateStoreRef::Borrowed(store),
            config,
        }
    }

    fn store(&self) -> &dyn StateStore {
        match &self.store {
            StateStoreRef::Owned(store) => store.as_ref(),
            StateStoreRef::Borrowed(store) => *store,
        }
    }

    fn store_mut(&mut self) -> &mut dyn StateStore {
        match &mut self.store {
            StateStoreRef::Owned(store) => store.as_mut(),
            StateStoreRef::Borrowed(store) => *store,
        }
    }

    /// Currently adopted snapshot, or `Err(Unavailable)` when the store
    /// cannot produce one truthfully.
    pub fn current_state(&self) -> Result<CognitiveState, StateKernelError> {
        self.store().current_state()
    }

    /// Current adopted revision.
    pub fn current_revision(&self) -> Result<u64, StateKernelError> {
        Ok(self.current_state()?.revision)
    }

    /// Identity revision as last committed (read-only; adoption never
    /// changes it).
    pub fn identity_revision(&self) -> Result<u64, StateKernelError> {
        self.store().identity_revision()
    }

    pub fn project(
        current: &CognitiveState,
        proposal: &StateProposal,
        commit_now: u64,
        config: &CognitionConfig,
    ) -> Result<CognitiveState, StateKernelError> {
        validate_proposal(current, proposal, commit_now, config)?;
        let mut after = proposal.after.clone();
        after.updated_at = effective_updated_at(after.updated_at, proposal.at);
        after.revision = current
            .revision
            .checked_add(1)
            .ok_or(StateKernelError::Unavailable)?;
        Ok(after)
    }

    /// Adopt a proposal iff it is still current, unexpired at
    /// `commit_now`, and valid at the authoritative boundary. Stale,
    /// expired, and invalid proposals change nothing in the store.
    pub fn apply(
        &mut self,
        proposal: StateProposal,
        commit_now: u64,
    ) -> Result<ApplyOutcome, StateKernelError> {
        let current = self.current_state()?;
        let adoption = ValidatedAdoption::validate(&current, &proposal, commit_now, &self.config)?;
        let revision = adoption.after().revision;
        let Some(sequence) = self.store_mut().adopt(adoption)? else {
            // Lost a race between read and CAS: report the fresh actual.
            return Err(StateKernelError::StaleRevision {
                actual: self.current_state()?.revision,
            });
        };
        Ok(ApplyOutcome { revision, sequence })
    }
}

/// Authoritative boundary validation, applied to every adoption before
/// any store write. Out-of-range values are *rejected*, never clamped:
/// clamping would silently launder a corrupt proposal into adopted
/// state. Pure and total — reads only the current snapshot and the
/// proposal.
fn validate_proposal(
    current: &CognitiveState,
    proposal: &StateProposal,
    commit_now: u64,
    config: &CognitionConfig,
) -> Result<(), StateKernelError> {
    if proposal.expected_revision != current.revision {
        return Err(StateKernelError::StaleRevision {
            actual: current.revision,
        });
    }
    if let Some(expiry) = proposal.expires_at
        && expiry <= commit_now
    {
        return Err(StateKernelError::Expired);
    }
    if proposal.at < current.updated_at || proposal.at > commit_now {
        return Err(StateKernelError::InvalidProposal);
    }
    validate_snapshot(&proposal.after, current, proposal.at, commit_now)?;
    validate_origin(current, &proposal.after, proposal.origin)?;
    let topic = proposal.semantic_topic.as_ref();
    let scope = &proposal.attention_scope;
    if proposal.origin == ProposalOrigin::Decay && *scope != AttentionScope::OwnerLocal {
        return Err(StateKernelError::InvalidProposal);
    }
    if matches!(
        proposal.origin,
        ProposalOrigin::Observe | ProposalOrigin::Intention | ProposalOrigin::Decay
    ) && !unchanged_outside_scope(current, &proposal.after, scope)
        && !unchanged_outside_scope(
            &crate::cognition::CognitiveDynamics::new(config.clone())
                .decay(current, proposal.at)
                .after,
            &proposal.after,
            scope,
        )
    {
        return Err(StateKernelError::InvalidProposal);
    }
    use ProposalOrigin::{SemanticAffect, SemanticAttention, SemanticIntention};
    if matches!(
        proposal.origin,
        SemanticAttention | SemanticAffect | SemanticIntention
    ) {
        let dynamics = crate::cognition::CognitiveDynamics::new(config.clone());
        let expected = match (proposal.origin, topic, proposal.affect_signal) {
            (SemanticAttention | SemanticIntention, Some(stimulus), None) => {
                dynamics.attend_in_scope(current, stimulus, scope, String::new(), proposal.at)
            }
            (SemanticAffect | SemanticIntention, topic, Some(signal)) => dynamics
                .apply_affect_in_scope(current, topic, signal, scope, String::new(), proposal.at),
            (SemanticIntention, None, None) => Some(dynamics.decay(current, proposal.at)),
            _ => None,
        };
        if expected.is_none_or(|mut candidate| {
            if proposal.origin == SemanticIntention {
                candidate.after.scheduler = proposal.after.scheduler;
            }
            candidate.after != proposal.after || candidate.semantic_topic != proposal.semantic_topic
        }) {
            return Err(StateKernelError::InvalidProposal);
        }
    } else if topic.is_some() || proposal.affect_signal.is_some() {
        return Err(StateKernelError::InvalidProposal);
    }
    if matches!(
        proposal.origin,
        ProposalOrigin::Intention | SemanticIntention
    ) && (next_formation(current.scheduler, proposal.at, config)
        != Some(proposal.after.scheduler)
        || !proposal.expires_at.is_some_and(|expiry| {
            expiry > proposal.at && expiry - proposal.at <= config.intention_ttl_ms.max(1)
        }))
    {
        return Err(StateKernelError::InvalidProposal);
    }
    validate_provenance(proposal)?;
    Ok(())
}

/// Range/monotonicity checks on the proposed snapshot itself, plus its
/// temporal relation to the current snapshot and to the proposal time.
fn validate_snapshot(
    after: &CognitiveState,
    current: &CognitiveState,
    proposal_at: u64,
    commit_now: u64,
) -> Result<(), StateKernelError> {
    //(updated_at is stamped by dynamics to the proposal time; a zero
    // updated_at means "unset" and is backfilled from proposal.at by the
    // dynamics path — the kernel remembers the pre-backfill value only
    // via proposal.at, so monotonicity is judged on the effective clock.)
    let updated_at = effective_updated_at(after.updated_at, proposal_at);
    if updated_at < current.updated_at || updated_at < proposal_at || updated_at > commit_now {
        return Err(StateKernelError::InvalidProposal);
    }
    if after.affect_updated_at > updated_at || after.affect_updated_at < current.affect_updated_at {
        return Err(StateKernelError::InvalidProposal);
    }
    if !after.affect.valence.is_finite()
        || !(-1.0..=1.0).contains(&after.affect.valence)
        || !after.affect.arousal.is_finite()
        || !(-1.0..=1.0).contains(&after.affect.arousal)
    {
        return Err(StateKernelError::InvalidProposal);
    }
    if !after.valid_conversation_attention() {
        return Err(StateKernelError::InvalidProposal);
    }
    for (topic, salience) in &after.attention.salience {
        if topic.trim().is_empty() || !salience.is_finite() || !(0.0..=1.0).contains(salience) {
            return Err(StateKernelError::InvalidProposal);
        }
    }
    if let Some(focus) = &after.attention.focus_topic {
        let valid = after
            .attention
            .salience
            .get(focus)
            .is_some_and(|value| *value > 0.0);
        if focus.trim().is_empty() || !valid {
            return Err(StateKernelError::InvalidProposal);
        }
    }
    if after
        .scheduler
        .last_formed_at
        .is_some_and(|last| last > updated_at)
        || after.scheduler.window_started_at.is_some_and(|start| {
            after
                .scheduler
                .last_formed_at
                .is_none_or(|last| start > last)
        })
    {
        return Err(StateKernelError::InvalidProposal);
    }
    Ok(())
}

fn unchanged_outside_scope(
    expected: &CognitiveState,
    after: &CognitiveState,
    scope: &AttentionScope,
) -> bool {
    if *scope != AttentionScope::OwnerLocal && expected.attention != after.attention {
        return false;
    }
    let other = |entry: &&aelia_domain::ConversationAttention| !matches!(scope, AttentionScope::Conversation(target) if target == &entry.scope);
    expected
        .conversation_attention
        .iter()
        .filter(other)
        .eq(after.conversation_attention.iter().filter(other))
}

fn effective_updated_at(updated_at: u64, proposal_at: u64) -> u64 {
    if updated_at == 0 {
        proposal_at
    } else {
        updated_at
    }
}

pub(crate) fn next_formation(
    current: SchedulerState,
    at: u64,
    config: &CognitionConfig,
) -> Option<SchedulerState> {
    if current.last_formed_at.is_some_and(|last| {
        at.checked_sub(last)
            .is_none_or(|elapsed| elapsed < config.scheduler_cooldown_ms.max(1))
    }) {
        return None;
    }
    let started_at = current.window_started_at.or(current.last_formed_at);
    if started_at.is_some_and(|start| start > at) || started_at.is_none() && current.depth != 0 {
        return None;
    }
    let (start, quota, depth) = match started_at {
        Some(start) if at - start < config.quota_window_ms.max(1) => (
            start,
            current.quota_remaining.min(config.scheduler_quota),
            current.depth,
        ),
        _ => (at, config.scheduler_quota, 0),
    };
    let depth = depth
        .checked_add(1)
        .filter(|depth| *depth <= config.scheduler_max_depth)?;
    Some(SchedulerState {
        last_formed_at: Some(at),
        quota_remaining: quota.checked_sub(1)?,
        depth,
        window_started_at: Some(start),
    })
}

/// Per-origin mutation rights, judged against the current snapshot:
/// - `Decay` may move affect toward neutral and may only *decay*
///   attention: every salience non-increasing, no new topics, focus
///   kept or released (never reassigned). It may never touch scheduler
///   bookkeeping. This matches `cognition::decay`, whose salience decay
///   and focus release are the mechanism that breaks attention lock —
///   they are decays, not arbitrary attention writes.
/// - `Observe` may change attention (and affect via decay composition)
///   but never scheduler bookkeeping;
/// - `Intention` may change attention and scheduler bookkeeping, and
///   must carry evidence (see [`validate_provenance`]).
fn validate_origin(
    current: &CognitiveState,
    after: &CognitiveState,
    origin: ProposalOrigin,
) -> Result<(), StateKernelError> {
    match origin {
        ProposalOrigin::Decay => {
            if after.scheduler != current.scheduler {
                return Err(StateKernelError::InvalidProposal);
            }
            if after.affect.valence.abs() > current.affect.valence.abs()
                || after.affect.arousal.abs() > current.affect.arousal.abs()
                || after.affect.valence.signum() != current.affect.valence.signum()
                    && current.affect.valence != 0.0
                    && after.affect.valence != 0.0
                || after.affect.arousal.signum() != current.affect.arousal.signum()
                    && current.affect.arousal != 0.0
                    && after.affect.arousal != 0.0
            {
                return Err(StateKernelError::InvalidProposal);
            }
            for (topic, value) in &after.attention.salience {
                let previous = current
                    .attention
                    .salience
                    .get(topic)
                    .copied()
                    .unwrap_or(0.0);
                if *value > previous {
                    return Err(StateKernelError::InvalidProposal);
                }
            }
            match (&current.attention.focus_topic, &after.attention.focus_topic) {
                (Some(kept), Some(next)) if kept == next => {}
                (_, None) => {}
                _ => return Err(StateKernelError::InvalidProposal),
            }
        }
        ProposalOrigin::Observe => {
            if after.scheduler != current.scheduler {
                return Err(StateKernelError::InvalidProposal);
            }
            // Observe may compose decay (affect magnitude non-increasing),
            // but it may not invent an affective jump. Explicit affect
            // producers must use a dedicated origin/mechanism, not relabel
            // an arbitrary snapshot as Observe.
            if after.affect.valence.abs() > current.affect.valence.abs()
                || after.affect.arousal.abs() > current.affect.arousal.abs()
            {
                return Err(StateKernelError::InvalidProposal);
            }
        }
        ProposalOrigin::Intention
        | ProposalOrigin::SemanticIntention
        | ProposalOrigin::SemanticAttention
        | ProposalOrigin::SemanticAffect => {}
    }
    Ok(())
}

/// Provenance presence: an `Intention` adoption must cite evidence; every
/// evidence ref, when present, must be a non-blank identifier. `Decay`
/// legitimately carries none (pure clock-driven transition).
fn validate_provenance(proposal: &StateProposal) -> Result<(), StateKernelError> {
    if matches!(
        proposal.origin,
        ProposalOrigin::Intention
            | ProposalOrigin::SemanticIntention
            | ProposalOrigin::SemanticAttention
            | ProposalOrigin::SemanticAffect
    ) && proposal.evidence_refs.is_empty()
    {
        return Err(StateKernelError::InvalidProposal);
    }
    if proposal.scope != "local"
        || proposal.evidence_refs.len() > 64
        || proposal.evidence_refs.iter().any(|reference| {
            reference.trim().is_empty()
                || reference.len() > 512
                || reference.chars().any(char::is_control)
        })
    {
        return Err(StateKernelError::InvalidProposal);
    }
    Ok(())
}

/// In-memory [`StateStore`] for tests and for the pre-controller slice.
/// Not durable; production uses the SQLite store. Adoption is a
/// compare-and-swap on the in-cell revision, so stale proposals fail
/// exactly like the durable store.
#[derive(Debug, Default)]
pub struct MemoryStateStore {
    cell: RefCell<CognitiveState>,
    /// Journal sequence counter (stands in for the canonical sequence the
    /// durable store assigns). Starts at 0; each adoption takes the next.
    sequence: u64,
}

impl MemoryStateStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Journal entries recorded so far (proposals, in adoption order).
    pub fn adoptions(&self) -> u64 {
        self.sequence
    }
}

impl StateStore for MemoryStateStore {
    fn current_state(&self) -> Result<CognitiveState, StateKernelError> {
        Ok(self.cell.borrow().clone())
    }

    fn adopt(&mut self, adoption: ValidatedAdoption<'_>) -> Result<Option<u64>, StateKernelError> {
        let mut cell = self.cell.borrow_mut();
        if *cell != *adoption.base() {
            return Ok(None);
        }
        *cell = adoption.after().clone();
        self.sequence = self.sequence.saturating_add(1);
        Ok(Some(self.sequence))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aelia_domain::{CognitionConfig, Interest};

    fn proposal(expected: u64) -> StateProposal {
        let mut after = CognitiveState::default();
        after.attention.set_salience("rust", 0.5);
        after.updated_at = 1;
        StateProposal::new(
            aelia_domain::ProposalOrigin::Observe,
            expected,
            vec!["t".into()],
            1,
            after,
        )
    }

    #[test]
    fn stale_proposal_is_rejected_without_mutation() {
        let mut kernel = StateKernel::owned(MemoryStateStore::new(), CognitionConfig::default());
        kernel.apply(proposal(0), 1).unwrap();
        let before = kernel.current_state().unwrap();
        assert_eq!(
            kernel.apply(proposal(0), 1),
            Err(StateKernelError::StaleRevision { actual: 1 })
        );
        assert_eq!(kernel.current_state().unwrap(), before);
    }

    #[test]
    fn expired_proposal_is_rejected_without_mutation() {
        let mut kernel = StateKernel::owned(MemoryStateStore::new(), CognitionConfig::default());
        let mut expired = proposal(0);
        expired.at = 10;
        expired.after.updated_at = 10;
        expired.expires_at = Some(10);
        // Expiry is judged at the commit clock: committing at the expiry
        // instant (20 >= 10) is expired even though proposal.at == 10.
        assert_eq!(kernel.apply(expired, 20), Err(StateKernelError::Expired));
        assert_eq!(kernel.current_state().unwrap(), CognitiveState::default());
    }

    #[test]
    fn out_of_range_proposal_is_rejected_without_mutation() {
        let mut kernel = StateKernel::owned(MemoryStateStore::new(), CognitionConfig::default());
        let mut bad = proposal(0);
        bad.after.attention.salience.insert("rust".into(), f32::NAN);
        assert_eq!(kernel.apply(bad, 1), Err(StateKernelError::InvalidProposal));
        assert_eq!(kernel.current_state().unwrap(), CognitiveState::default());
    }

    #[test]
    fn config_defaults_are_declared() {
        let config = CognitionConfig::new(vec![Interest::new("rust", &["rust"])], 0.25);
        assert_eq!(config.focus_margin, 0.25);
    }
}
