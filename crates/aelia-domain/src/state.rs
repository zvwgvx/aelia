#![forbid(unsafe_code)]

//! Minimal deterministic cognitive state (Task 7). These types are pure data:
//! `CognitiveState` is the adopted runtime snapshot, `StateProposal` is the
//! only way to change it, and `CognitionConfig` carries the declared
//! interest topics and tuning constants. No I/O, no LLM calls: affect and
//! attention are computed by deterministic rules in `aelia-core`.
//!
//! Invariants:
//! - `CognitiveState.revision` starts at 0 and advances by exactly 1 per
//!   adopted proposal (StateKernel-min). A proposal built against an older
//!   expected revision is stale and changes nothing.
//! - `AffectState` is always clamped to [-1, 1] on both axes; non-finite
//!   inputs collapse to neutral components.
//! - Salience is per-topic, clamped to [0, 1]; `focus_topic` records which
//!   topic currently holds attention, if any.
//! - Affect/attention mutations never touch identity revision. Identity is
//!   owned by a separate writer (Task 10); this module only stores the
//!   `identity_revision` a decision was made against.

use crate::ConversationScope;
use std::collections::BTreeMap;

/// Runtime affect, decoupled from identity. Always within [-1, 1] per axis.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct AffectState {
    pub valence: f32,
    pub arousal: f32,
}

fn clamp_axis(value: f32) -> f32 {
    if value.is_nan() {
        0.0
    } else {
        value.clamp(-1.0, 1.0)
    }
}

impl AffectState {
    /// Neutral affect (0, 0).
    pub const NEUTRAL: Self = Self {
        valence: 0.0,
        arousal: 0.0,
    };

    /// Construct with both axes clamped to [-1, 1]; NaN collapses to 0 and
    /// infinities clamp to the nearest bound.
    pub fn new(valence: f32, arousal: f32) -> Self {
        Self {
            valence: clamp_axis(valence),
            arousal: clamp_axis(arousal),
        }
    }

    /// Clamp an existing (possibly hand-built) value into range.
    pub fn clamped(self) -> Self {
        Self::new(self.valence, self.arousal)
    }
}

/// Attention focus and per-topic salience. Salience values live in [0, 1];
/// topics with no entry have salience 0.
#[derive(Clone, Debug, Default, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct AttentionState {
    pub focus_topic: Option<String>,
    pub salience: BTreeMap<String, f32>,
}

impl AttentionState {
    /// Salience of a topic (0 when untracked).
    pub fn salience_of(&self, topic: &str) -> f32 {
        self.salience.get(topic).copied().unwrap_or(0.0)
    }

    /// Insert/replace a topic salience, clamped to [0, 1]; NaN becomes 0.
    pub fn set_salience(&mut self, topic: &str, value: f32) {
        let value = if value.is_nan() {
            0.0
        } else {
            value.clamp(0.0, 1.0)
        };
        self.salience.insert(topic.to_owned(), value);
    }

    /// Builder form of [`AttentionState::set_salience`].
    pub fn with_salience(mut self, topic: &str, value: f32) -> Self {
        self.set_salience(topic, value);
        self
    }
}

#[derive(Clone, Debug, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ConversationAttention {
    pub scope: ConversationScope,
    pub attention: AttentionState,
}

/// Scheduler bookkeeping carried in adopted state: cooldown/quota/depth
/// survive restarts because they are part of `CognitiveState`.
///
/// Quota is a *windowed* allowance, not a lifetime budget: it refills
/// to the declared quota (and chain depth resets) once `now` passes
/// `window_started_at + quota_window_ms`. The window is anchored at the
/// first formation after a refill (or cold start), so an idle scheduler
/// does not bank windows. All timestamps are ms epoch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SchedulerState {
    pub last_formed_at: Option<u64>,
    pub quota_remaining: u16,
    pub depth: u16,
    /// Ms epoch when the current quota window opened; `None` before the
    /// first formation (cold state seeds quota from declared config).
    pub window_started_at: Option<u64>,
}

impl SchedulerState {
    pub fn new(quota_remaining: u16) -> Self {
        Self {
            last_formed_at: None,
            quota_remaining,
            depth: 0,
            window_started_at: None,
        }
    }
}

/// One declared interest: a named topic and the lowercase substring terms
/// matched against observation text. Matching is deterministic substring
/// search over the lowercased text; the first matching interest (in config
/// order) wins.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Interest {
    pub topic: String,
    pub terms: Vec<String>,
}

impl Interest {
    pub fn new(topic: impl Into<String>, terms: &[&str]) -> Self {
        Self {
            topic: topic.into(),
            terms: terms.iter().map(|term| term.to_lowercase()).collect(),
        }
    }

    /// Does this interest's topic or any of its terms appear in `text`
    /// (already lowercased by the caller)? Case-insensitive substring match.
    pub fn matches(&self, lowered_text: &str) -> bool {
        lowered_text.contains(&self.topic.to_lowercase())
            || self.terms.iter().any(|term| lowered_text.contains(term))
    }
}

/// Declared cognition tuning: interest topics, the focus-capture margin,
/// salience gains, scheduler bounds and the affect decay half-life.
///
/// Every constant here is declared config, read by the deterministic
/// dynamics; nothing is derived from a caller-supplied `relevant: bool`.
#[derive(Clone, Debug, PartialEq)]
pub struct CognitionConfig {
    pub interests: Vec<Interest>,
    /// A challenger topic must exceed the current focus salience by more
    /// than this margin to capture focus. Declared per plan Task 7.
    pub focus_margin: f32,
    /// Salience added per matching term for addressed input.
    pub addressed_gain: f32,
    /// Salience added per matching term for overheard input (weak).
    pub overheard_gain: f32,
    /// Minimum ms between formed intentions. All durations in this
    /// config are milliseconds (the system clock unit is ms epoch).
    pub scheduler_cooldown_ms: u64,
    /// Intentions allowed per quota window (see `quota_window_ms`).
    pub scheduler_quota: u16,
    /// Length of one quota window in ms. A window with no formation
    /// never opens: the quota is a per-window allowance anchored at the
    /// first formation after a refill, not a lifetime budget.
    pub quota_window_ms: u64,
    /// Maximum chained formations (scheduler `depth`) per window;
    /// formation is blocked at the cap even if quota remains.
    pub scheduler_max_depth: u16,
    /// Lifetime of a formed intention candidate, in ms from `now`.
    pub intention_ttl_ms: u64,
    /// Affect decay half-life in milliseconds; 0 disables decay.
    pub affect_half_life_ms: u64,
    /// Salience decay half-life in ms; 0 disables salience decay (and
    /// the focus release that depends on it).
    pub salience_half_life_ms: u64,
    /// Focus whose (decayed) salience falls below this is released, so
    /// attention cannot lock forever at the salience ceiling.
    pub focus_release_salience: f32,
    /// Affect components below this magnitude snap to neutral on decay.
    pub affect_epsilon: f32,
    /// Minimum post-raise salience an addressed topic needs before the
    /// executive/scheduler treat it as worth acting on. Below it,
    /// addressed interest input is declined (executive) / does not
    /// form an intention (scheduler), even though it matched.
    pub engagement_salience_threshold: f32,
}

impl Default for CognitionConfig {
    fn default() -> Self {
        Self {
            interests: Vec::new(),
            focus_margin: 0.25,
            addressed_gain: 0.5,
            overheard_gain: 0.15,
            scheduler_cooldown_ms: 30_000,
            scheduler_quota: 4,
            quota_window_ms: 60_000,
            scheduler_max_depth: 8,
            intention_ttl_ms: 30_000,
            affect_half_life_ms: 60_000,
            salience_half_life_ms: 60_000,
            focus_release_salience: 0.05,
            affect_epsilon: 0.01,
            engagement_salience_threshold: 0.0,
        }
    }
}

impl CognitionConfig {
    pub fn new(interests: Vec<Interest>, focus_margin: f32) -> Self {
        Self {
            interests,
            focus_margin: focus_margin.clamp(0.0, 1.0),
            ..Self::default()
        }
    }

    pub fn with_affect_half_life_ms(mut self, half_life_ms: u64) -> Self {
        self.affect_half_life_ms = half_life_ms;
        self
    }

    /// First interest (config order) matching `text`, if any. Matching is
    /// case-insensitive substring search.
    pub fn match_interest(&self, text: &str) -> Option<&Interest> {
        let lowered = text.to_lowercase();
        self.interests
            .iter()
            .find(|interest| interest.matches(&lowered))
    }
}

/// Adopted cognitive snapshot for one entity. `revision` is advanced only
/// by the StateKernel on adoption; dynamics proposals carry
/// `after.revision == current.revision`.
///
/// Clock fields are ms epoch. `updated_at` is the last *observed*
/// transition time; `affect_updated_at` is when affect was last set or
/// decay-applied, so decay measures elapsed time from the affect value
/// itself — intervening observations must not restart the decay clock
/// (freeze-audit defect: decay measured from `updated_at`, which every
/// observation rewrites). `#[serde(default)]`-style tolerance: persisted
/// snapshots without `affect_updated_at` decode it as 0 in the infra
/// layer and dynamics treat 0 as `updated_at` (legacy fallback).
#[derive(Clone, Debug, PartialEq)]
pub struct CognitiveState {
    pub revision: u64,
    pub attention: AttentionState,
    pub conversation_attention: Vec<ConversationAttention>,
    pub affect: AffectState,
    pub affect_updated_at: u64,
    pub scheduler: SchedulerState,
    pub updated_at: u64,
}

pub const MAX_CONVERSATION_ATTENTION: usize = 64;
pub const MAX_CONVERSATION_TOPICS: usize = 16;

impl CognitiveState {
    pub fn attention_for(&self, scope: &AttentionScope) -> Option<&AttentionState> {
        match scope {
            AttentionScope::OwnerLocal => Some(&self.attention),
            AttentionScope::Conversation(scope) => self
                .conversation_attention
                .iter()
                .find(|entry| entry.scope == *scope)
                .map(|entry| &entry.attention),
            AttentionScope::Unattributed => None,
        }
    }

    pub fn valid_conversation_attention(&self) -> bool {
        self.conversation_attention.len() <= MAX_CONVERSATION_ATTENTION
            && self
                .conversation_attention
                .iter()
                .enumerate()
                .all(|(i, entry)| {
                    entry.scope.is_valid()
                        && (entry.scope.platform != crate::Platform::LocalChat
                            || (entry.scope.account == "operator"
                                && (entry.scope.kind == crate::ConversationKind::Direct)
                                    == entry.scope.thread.is_some()))
                        && !self.conversation_attention[..i]
                            .iter()
                            .any(|prior| prior.scope == entry.scope)
                        && !entry.attention.salience.is_empty()
                        && entry.attention.salience.len() <= MAX_CONVERSATION_TOPICS
                        && entry.attention.salience.iter().all(|(topic, strength)| {
                            !topic.trim().is_empty()
                                && topic.len() <= 128
                                && (0.0..=1.0).contains(strength)
                        })
                        && entry
                            .attention
                            .focus_topic
                            .as_ref()
                            .is_none_or(|topic| entry.attention.salience_of(topic) > 0.0)
                })
    }
}

impl Default for CognitiveState {
    fn default() -> Self {
        Self {
            revision: 0,
            attention: AttentionState::default(),
            conversation_attention: Vec::new(),
            affect: AffectState::NEUTRAL,
            affect_updated_at: 0,
            scheduler: SchedulerState::default(),
            updated_at: 0,
        }
    }
}

/// Why a proposal exists. Recorded in the journal so the adoption trail is
/// auditable without payloads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProposalOrigin {
    Observe,
    Decay,
    Intention,
    SemanticIntention,
    SemanticAttention,
    SemanticAffect,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AffectValence {
    Negative,
    Neutral,
    Positive,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AffectActivation {
    Calming,
    Neutral,
    Activating,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AffectSignal {
    pub valence: AffectValence,
    pub activation: AffectActivation,
    pub strength_percent: u8,
}

impl ProposalOrigin {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Observe => "observe",
            Self::Decay => "decay",
            Self::Intention => "intention",
            Self::SemanticIntention => "semantic_intention",
            Self::SemanticAttention => "semantic_attention",
            Self::SemanticAffect => "semantic_affect",
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn from_str(value: &str) -> Option<Self> {
        match value {
            "observe" => Some(Self::Observe),
            "decay" => Some(Self::Decay),
            "intention" => Some(Self::Intention),
            "semantic_intention" => Some(Self::SemanticIntention),
            "semantic_attention" => Some(Self::SemanticAttention),
            "semantic_affect" => Some(Self::SemanticAffect),
            _ => None,
        }
    }
}

/// A proposed, not-yet-adopted cognitive transition. `expected_revision`
/// is the revision the proposal was computed against; adopting it under a
/// different current revision is a stale-proposal conflict and must leave
/// adopted state untouched (no partial mutation).
#[derive(Clone, Debug, PartialEq)]
pub struct StateProposal {
    pub origin: ProposalOrigin,
    /// Visibility/scope tag persisted with the journal event.
    pub scope: String,
    pub expected_revision: u64,
    /// Evidence/turn references backing the transition.
    pub evidence_refs: Vec<String>,
    /// Optional expiry (ms epoch); an expired proposal is refused.
    pub expires_at: Option<u64>,
    /// Proposal time (ms epoch, monotonic caller clock).
    pub at: u64,
    /// The full post-transition snapshot; `after.revision` is ignored on
    /// adoption (the kernel writes `expected_revision + 1`).
    pub after: CognitiveState,
    pub affect_signal: Option<AffectSignal>,
    pub semantic_topic: Option<SemanticTopic>,
    pub attention_scope: AttentionScope,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum AttentionScope {
    #[default]
    OwnerLocal,
    Conversation(ConversationScope),
    Unattributed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TopicPriority {
    Passing,
    Substantive,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SemanticTopic {
    pub label: String,
    pub priority: TopicPriority,
    pub addressed: bool,
}

impl AttentionScope {
    pub fn for_conversation(scope: Option<&ConversationScope>, audience: &crate::Audience) -> Self {
        match (scope, audience) {
            (Some(scope), crate::Audience::Group | crate::Audience::Participant(_)) => {
                Self::Conversation(scope.clone())
            }
            (None, crate::Audience::Group) => Self::OwnerLocal,
            _ => Self::Unattributed,
        }
    }
}

impl StateProposal {
    pub fn new(
        origin: ProposalOrigin,
        expected_revision: u64,
        evidence_refs: Vec<String>,
        at: u64,
        after: CognitiveState,
    ) -> Self {
        Self {
            origin,
            scope: "local".into(),
            expected_revision,
            evidence_refs,
            expires_at: None,
            at,
            after,
            affect_signal: None,
            semantic_topic: None,
            attention_scope: AttentionScope::default(),
        }
    }
}
