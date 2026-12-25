#![forbid(unsafe_code)]

//! Minimal deterministic cognitive dynamics (Task 7 + freeze-audit fixes).
//!
//! One mechanism decides attention, affect and (via the scheduler)
//! intention formation:
//! - `observe` matches observation text against the declared interest
//!   topics in [`CognitionConfig`] — never a caller-supplied `relevant`
//!   bool. Addressed input raises salience strongly, overheard input
//!   weakly. Focus changes only when the challenger's salience exceeds
//!   the current focus salience by more than the declared margin.
//! - Own output is never self-exciting: it raises no salience and forms
//!   no intention (origin check first, before any matching).
//! - Decay is applied *inside* `observe` as well as by the standalone
//!   `decay` pass, and measures elapsed time from dedicated anchors
//!   (`affect_updated_at` for affect, `updated_at` for salience), so
//!   intervening observations cannot restart the decay clock.
//! - Salience decays toward 0 with the declared half-life; a focus
//!   whose decayed salience drops below the release threshold is
//!   dropped, so attention cannot lock forever at the salience ceiling.
//!   Immediate challengers still need the hysteresis margin.
//! - Overheard input never captures an empty focus: only addressed
//!   input can take focus from `None`.
//!
//! Everything is pure and deterministic: no LLM call, no clock reads
//! (callers pass `now`, ms epoch), no randomness.

pub mod decision;

pub use aelia_domain::TopicPriority;
use aelia_domain::{
    AffectActivation, AffectSignal, AffectState, AffectValence, AttentionScope, AttentionState,
    CognitionConfig, CognitiveState, ConversationAttention, Interest, MAX_CONVERSATION_ATTENTION,
    MAX_CONVERSATION_TOPICS, ProposalOrigin, SemanticTopic, StateProposal,
};

/// The input side of an observation, decoupled from the social envelope
/// (which the executive keeps). `addressed` is the routing fact (was this
/// entity the addressed recipient); interest relevance is *derived* from
/// `text` here, not asserted by the caller.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ObservationInput {
    pub text: String,
    pub addressed: bool,
    pub own_output: bool,
    pub evidence_refs: Vec<String>,
    pub attention_scope: AttentionScope,
}

impl ObservationInput {
    pub fn new(text: impl Into<String>, addressed: bool, own_output: bool) -> Self {
        Self {
            text: text.into(),
            addressed,
            own_output,
            evidence_refs: Vec::new(),
            attention_scope: AttentionScope::default(),
        }
    }

    pub fn with_attention_scope(mut self, scope: AttentionScope) -> Self {
        self.attention_scope = scope;
        self
    }

    pub fn with_evidence(mut self, evidence_refs: Vec<String>) -> Self {
        self.evidence_refs = evidence_refs;
        self
    }
}

pub const MAX_SEMANTIC_TOPICS: usize = MAX_CONVERSATION_TOPICS;

pub fn valid_semantic_topic(topic: &str) -> bool {
    (3..=48).contains(&topic.len())
        && topic
            .split('-')
            .all(|word| !word.is_empty() && word.bytes().all(|b| b.is_ascii_lowercase()))
}

/// Deterministic attention/affect dynamics over a declared config.
#[derive(Clone, Debug)]
pub struct CognitiveDynamics {
    config: CognitionConfig,
}

/// Outcome detail of an observe pass, useful to the executive/scheduler
/// without re-matching text.
#[derive(Clone, Debug, PartialEq)]
pub struct ObserveEffect {
    /// Matched interest topic, if any.
    pub matched_topic: Option<String>,
    /// Salience of the matched topic after the update (0 if none).
    pub matched_salience: f32,
    /// True when own output short-circuited the pass.
    pub own_output: bool,
}

impl CognitiveDynamics {
    pub fn new(config: CognitionConfig) -> Self {
        Self { config }
    }

    pub fn config(&self) -> &CognitionConfig {
        &self.config
    }

    /// First declared interest matching `text` (case-insensitive substring
    /// over topic/terms), if any.
    pub fn match_interest(&self, text: &str) -> Option<&Interest> {
        self.config.match_interest(text)
    }

    /// Apply elapsed-time decay to `after` in place: affect from
    /// `affect_updated_at`, salience from `updated_at`, and focus
    /// release. Anchors advance to `now` only when the corresponding
    /// decay is enabled and time actually moved forward; a backwards
    /// clock leaves state untouched rather than growing it.
    fn apply_decay(&self, state: &mut CognitiveState, now: u64) {
        // Affect anchor: explicit affect_updated_at, falling back to
        // updated_at for legacy snapshots that predate the field (both
        // zero for the default state, where affect is neutral anyway).
        let from_affect = if state.affect_updated_at > 0 {
            state.affect_updated_at
        } else {
            state.updated_at
        };
        if self.config.affect_half_life_ms > 0 && now > from_affect {
            state.affect = decayed_affect(
                state.affect.clamped(),
                from_affect,
                now,
                self.config.affect_half_life_ms,
                self.config.affect_epsilon,
            );
            state.affect_updated_at = now;
        }
        let from_salience = state.updated_at;
        if self.config.salience_half_life_ms > 0 && now > from_salience {
            let factor = decay_factor(from_salience, now, self.config.salience_half_life_ms);
            let weakest_gain = [self.config.overheard_gain, self.config.addressed_gain]
                .into_iter()
                .filter(|gain| *gain > 0.0)
                .min_by(f32::total_cmp)
                .unwrap_or(0.0);
            let forget_below = self.config.focus_release_salience.min(weakest_gain * 0.125);
            for attention in std::iter::once(&mut state.attention).chain(
                state
                    .conversation_attention
                    .iter_mut()
                    .map(|entry| &mut entry.attention),
            ) {
                attention.salience.retain(|_, value| {
                    *value = (*value * factor).clamp(0.0, 1.0);
                    *value > 0.0 && *value >= forget_below
                });
            }
        }
        // Focus release: a focus whose salience has decayed below the
        // release threshold no longer holds attention. This is what
        // lets a challenger eventually capture (observe) and what
        // `decay` reports.
        for attention in std::iter::once(&mut state.attention).chain(
            state
                .conversation_attention
                .iter_mut()
                .map(|entry| &mut entry.attention),
        ) {
            if let Some(focus) = &attention.focus_topic
                && (attention.salience_of(focus) <= 0.0
                    || attention.salience_of(focus) < self.config.focus_release_salience)
            {
                attention.salience.remove(focus);
                attention.focus_topic = None;
            }
        }
        state
            .conversation_attention
            .retain(|entry| !entry.attention.salience.is_empty());
    }

    /// Compute the attention transition for one observation. Returns the
    /// effect summary plus the proposal; the proposal's
    /// `expected_revision` is `current.revision` so the kernel rejects it
    /// if the adopted state moved meanwhile. Applying the proposal is the
    /// kernel's job — this function mutates nothing.
    ///
    /// Decay is applied first (see [`Self::apply_decay`]), so elapsed
    /// time is honored however many observations intervened. Own output
    /// short-circuits *before* decay too: it must not advance anchors
    /// or change anything adoptable.
    pub fn observe_effect(
        &self,
        current: &CognitiveState,
        input: &ObservationInput,
        now: u64,
    ) -> (ObserveEffect, StateProposal) {
        let mut after = current.clone();

        if input.own_output {
            // Own output never raises salience, captures focus, or
            // advances decay anchors. The proposal is a pure no-op copy
            // (callers that adopt every observe proposal should skip
            // adopting own-output proposals entirely).
            let effect = ObserveEffect {
                matched_topic: None,
                matched_salience: 0.0,
                own_output: true,
            };
            let proposal = StateProposal::new(
                ProposalOrigin::Observe,
                current.revision,
                input.evidence_refs.clone(),
                now,
                after,
            );
            return (effect, proposal);
        }

        self.apply_decay(&mut after, now);
        after.updated_at = now;

        let matched = self.config.match_interest(&input.text);
        let mut matched_topic = None;
        let mut matched_salience = 0.0f32;

        if let Some(interest) = matched
            && (!matches!(input.attention_scope, AttentionScope::Conversation(_))
                || !interest.topic.trim().is_empty() && interest.topic.len() <= 128)
            && let Some(attention) = attention_for_update(&mut after, &input.attention_scope)
        {
            // Count matching terms (topic counts as a term) for gain.
            let lowered = input.text.to_lowercase();
            let mut hits = usize::from(lowered.contains(&interest.topic.to_lowercase()));
            hits += interest
                .terms
                .iter()
                .filter(|term| lowered.contains(term.as_str()))
                .count();
            let gain = if input.addressed {
                self.config.addressed_gain
            } else {
                self.config.overheard_gain
            };
            let topic = &interest.topic;
            let raised = (attention.salience_of(topic) + gain * hits as f32).clamp(0.0, 1.0);
            let limit = matches!(input.attention_scope, AttentionScope::Conversation(_))
                .then_some(MAX_CONVERSATION_TOPICS);
            if raise_attention(attention, topic, raised, limit) {
                matched_topic = Some(topic.clone());
                matched_salience = raised;

                // Focus capture with hysteresis:
                // - the current focus always holds (re-raise);
                // - a challenger must beat the current focus salience by
                //   more than the declared margin;
                // - with no focus, only *addressed* input captures —
                //   overheard input registers salience weakly but never
                //   takes an empty focus on its own.
                let capture = match &attention.focus_topic {
                    None => input.addressed && raised > 0.0,
                    Some(focus) if focus == topic => true,
                    Some(focus) => raised > attention.salience_of(focus) + self.config.focus_margin,
                };
                if capture {
                    attention.focus_topic = Some(topic.clone());
                }
            }
        }
        after
            .conversation_attention
            .retain(|entry| !entry.attention.salience.is_empty());

        let effect = ObserveEffect {
            matched_topic,
            matched_salience,
            own_output: false,
        };
        let mut proposal = StateProposal::new(
            ProposalOrigin::Observe,
            current.revision,
            input.evidence_refs.clone(),
            now,
            after,
        );
        proposal.attention_scope = input.attention_scope.clone();
        (effect, proposal)
    }

    pub fn attend_to_topic(
        &self,
        current: &CognitiveState,
        stimulus: &SemanticTopic,
        evidence: String,
        now: u64,
    ) -> Option<StateProposal> {
        self.attend_in_scope(
            current,
            stimulus,
            &AttentionScope::OwnerLocal,
            evidence,
            now,
        )
    }

    pub fn attend_in_scope(
        &self,
        current: &CognitiveState,
        stimulus: &SemanticTopic,
        scope: &AttentionScope,
        evidence: String,
        now: u64,
    ) -> Option<StateProposal> {
        let topic = stimulus.label.as_str();
        if !valid_semantic_topic(topic) || now < current.updated_at {
            return None;
        }
        let mut after = current.clone();
        self.apply_decay(&mut after, now);
        let gain = if stimulus.addressed {
            self.config.addressed_gain
        } else {
            self.config.overheard_gain
        } * match stimulus.priority {
            TopicPriority::Passing => 0.25,
            TopicPriority::Substantive => 0.75,
        };
        let attention = attention_for_update(&mut after, scope)?;
        let previous = attention.salience_of(topic);
        let raised = (previous + gain).clamp(0.0, 1.0);
        if raised <= previous {
            return None;
        }
        let capture = match &attention.focus_topic {
            None => {
                stimulus.addressed
                    && (stimulus.priority == TopicPriority::Substantive
                        || previous >= self.config.focus_release_salience)
                    && raised >= self.config.focus_release_salience
            }
            Some(focus) if focus == topic => false,
            Some(focus) => raised > attention.salience_of(focus) + self.config.focus_margin,
        };
        if !raise_attention(attention, topic, raised, Some(MAX_SEMANTIC_TOPICS)) {
            return None;
        }
        if capture {
            attention.focus_topic = Some(topic.to_owned());
        }
        after.updated_at = now;
        let mut proposal = StateProposal::new(
            ProposalOrigin::SemanticAttention,
            current.revision,
            vec![evidence],
            now,
            after,
        );
        proposal.semantic_topic = Some(stimulus.clone());
        proposal.attention_scope = scope.clone();
        Some(proposal)
    }

    pub fn apply_semantic_affect(
        &self,
        current: &CognitiveState,
        topic: Option<&SemanticTopic>,
        signal: AffectSignal,
        evidence: String,
        now: u64,
    ) -> Option<StateProposal> {
        self.apply_affect_in_scope(
            current,
            topic,
            signal,
            &AttentionScope::OwnerLocal,
            evidence,
            now,
        )
    }

    pub fn apply_affect_in_scope(
        &self,
        current: &CognitiveState,
        topic: Option<&SemanticTopic>,
        signal: AffectSignal,
        scope: &AttentionScope,
        evidence: String,
        now: u64,
    ) -> Option<StateProposal> {
        if now < current.updated_at
            || !(1..=100).contains(&signal.strength_percent)
            || (signal.valence == AffectValence::Neutral
                && signal.activation == AffectActivation::Neutral)
        {
            return None;
        }
        let attention = topic.and_then(|stimulus| {
            self.attend_in_scope(current, stimulus, scope, evidence.clone(), now)
        });
        let (mut after, semantic_topic) = match attention {
            Some(proposal) => (proposal.after, proposal.semantic_topic),
            None => {
                let mut after = current.clone();
                self.apply_decay(&mut after, now);
                (after, None)
            }
        };
        let strength = f32::from(signal.strength_percent) / 100.0;
        let adjusted = AffectState {
            valence: after.affect.valence
                + strength
                    * match signal.valence {
                        AffectValence::Negative => -0.08,
                        AffectValence::Neutral => 0.0,
                        AffectValence::Positive => 0.08,
                    },
            arousal: after.affect.arousal
                + strength
                    * match signal.activation {
                        AffectActivation::Calming => -0.06,
                        AffectActivation::Neutral => 0.0,
                        AffectActivation::Activating => 0.06,
                    },
        }
        .clamped();
        if adjusted == after.affect {
            return None;
        }
        after.affect = adjusted;
        after.affect_updated_at = now;
        after.updated_at = now;
        let mut proposal = StateProposal::new(
            ProposalOrigin::SemanticAffect,
            current.revision,
            vec![evidence],
            now,
            after,
        );
        proposal.affect_signal = Some(signal);
        proposal.semantic_topic = semantic_topic;
        proposal.attention_scope = scope.clone();
        Some(proposal)
    }

    /// Convenience: just the proposal from [`Self::observe_effect`].
    pub fn observe(
        &self,
        current: &CognitiveState,
        input: &ObservationInput,
        now: u64,
    ) -> StateProposal {
        self.observe_effect(current, input, now).1
    }

    /// Decay pass: affect toward neutral and salience toward 0 with the
    /// declared half-lives, releasing a negligible-salience focus. Time
    /// is measured from the dedicated anchors (`affect_updated_at` /
    /// `updated_at`), never from proposal counters, so repeated
    /// intervening observations cannot inflate or freeze decay. Decay
    /// never touches identity.
    pub fn decay(&self, current: &CognitiveState, now: u64) -> StateProposal {
        let mut after = current.clone();
        self.apply_decay(&mut after, now);
        after.updated_at = now;
        StateProposal::new(
            ProposalOrigin::Decay,
            current.revision,
            Vec::new(),
            now,
            after,
        )
    }

    /// Attention view helper: salience of a topic in a snapshot.
    pub fn salience(state: &AttentionState, topic: &str) -> f32 {
        state.salience_of(topic)
    }
}

fn attention_for_update<'a>(
    state: &'a mut CognitiveState,
    scope: &AttentionScope,
) -> Option<&'a mut AttentionState> {
    match scope {
        AttentionScope::OwnerLocal => Some(&mut state.attention),
        AttentionScope::Conversation(scope) => {
            let entries = &mut state.conversation_attention;
            if let Some(index) = entries.iter().position(|entry| entry.scope == *scope) {
                return Some(&mut entries[index].attention);
            }
            if entries.len() >= MAX_CONVERSATION_ATTENTION {
                return None;
            }
            entries.push(ConversationAttention {
                scope: scope.clone(),
                attention: AttentionState::default(),
            });
            entries.last_mut().map(|entry| &mut entry.attention)
        }
        AttentionScope::Unattributed => None,
    }
}

fn raise_attention(
    attention: &mut AttentionState,
    topic: &str,
    raised: f32,
    limit: Option<usize>,
) -> bool {
    if let Some(limit) = limit
        && !attention.salience.contains_key(topic)
    {
        if raised <= 0.0 {
            return false;
        }
        if attention.salience.len() >= limit {
            let Some((key, value)) = attention
                .salience
                .iter()
                .filter(|(key, _)| Some(*key) != attention.focus_topic.as_ref())
                .min_by(|(_, a), (_, b)| a.total_cmp(b))
            else {
                return false;
            };
            if raised <= *value {
                return false;
            }
            let key = key.clone();
            attention.salience.remove(&key);
        }
    }
    attention.set_salience(topic, raised);
    true
}

/// Exponential decay multiplier for `elapsed / half_life` halvings.
/// Backwards (or zero) elapsed time is a no-op factor of 1.
pub fn decay_factor(from_ms: u64, to_ms: u64, half_life_ms: u64) -> f32 {
    if half_life_ms == 0 || to_ms <= from_ms {
        return 1.0;
    }
    let elapsed = (to_ms - from_ms) as f64;
    0.5f64.powf(elapsed / half_life_ms as f64) as f32
}

/// Pure affect decay: exponential approach to neutral with a declared
/// half-life, snapped to exact neutral under `epsilon`. A half-life of 0
/// disables decay (returns the clamped input); backwards clocks are a
/// no-op rather than negative-time growth.
pub fn decayed_affect(
    affect: AffectState,
    from_ms: u64,
    to_ms: u64,
    half_life_ms: u64,
    epsilon: f32,
) -> AffectState {
    let clamped = affect.clamped();
    let factor = decay_factor(from_ms, to_ms, half_life_ms);
    let snap = |value: f32| {
        let value = value * factor;
        if value.abs() < epsilon { 0.0 } else { value }
    };
    AffectState::new(snap(clamped.valence), snap(clamped.arousal))
}
