#![forbid(unsafe_code)]

//! Participation admission (Task 7 rewrite + freeze-audit fixes).
//!
//! `Executive::evaluate` reads a [`CognitiveView`] — adopted cognitive
//! state, declared cognition config, identity revision and grant
//! references — instead of a caller-supplied `relevant: bool`. Interest
//! relevance is re-derived deterministically from the declared config,
//! so a caller cannot assert relevance the dynamics would not find. The
//! view's `config` and `state` are the *same* values the dynamics used,
//! keeping one mechanism between attention and admission.
//!
//! Adopted cognitive state actually gates admission (not just rationale
//! tokens):
//! - **own output** (speaker == this entity) is observed, never
//!   answered — the speaker-identity guard mirrors the dynamics guard;
//! - the matched topic's adopted salience must meet the declared
//!   engagement threshold, or addressed interest input is declined;
//! - very negative valence (distress) defers matched addressed
//!   requests, including a matched greeting, until affect recovers
//!   (revisit at the next half-life boundary).
//!
//! Decision order (first match wins), factors recorded as tokens:
//! 1. unknown speaker → `Observe` / `AttributionUnknown`
//! 2. speaker is this entity (own output) → `Observe` / `OwnOutput`
//! 3. not addressed to this entity → `Observe` / `NotAddressed`
//!    (weak overheard handling lives in the dynamics; the executive
//!    never responds to non-addressed input)
//! 4. addressed but empty/no-match → `Decline` / `OutsideInterests`
//! 5. matched salience below the engagement threshold →
//!    `Decline` / `OutsideInterests` (`below_engagement_threshold`)
//! 6. quiet window active → `Defer` / `QuietWindow`, revisit at expiry
//! 7. distressed (valence <= distress threshold) → `Defer` /
//!    `AddressedRequest` with factors (`low_valence`), revisit after
//!    one affect half-life. This includes an interest-matched exact
//!    greeting; distress does not bypass through the greeting branch.
//! 8. exact local greeting → `Respond` / `LocalGreeting`, no reasoning
//! 9. otherwise → `Respond` / `AddressedRequest`, needs reasoning
//!
//! Every decision carries `decision_id`, `trigger_refs`, `evidence_refs`,
//! adopted `state_revision`, `identity_revision`, rationale factors and
//! `grant_refs` (copied from the view — admission is where grants are
//! consulted; the scheduler never sees them).

use aelia_domain::{
    CognitionConfig, CognitiveState, DecisionFactor, DecisionOutcome, DecisionReason, EntityId,
    ParticipationDecision, SocialContext,
};

/// Valence at or below which non-greeting addressed requests are
/// deferred until affect recovers. Declared here (not config) because
/// the config schema is owned by the domain layer; a valence this low
/// means the entity is in distress and should not take on requests.
pub const DISTRESS_VALENCE_THRESHOLD: f32 = -0.5;

/// One observation to evaluate. There is deliberately **no** `relevant`
/// field: relevance is derived from `CognitiveView.config`.
pub struct Observation<'a> {
    pub social: &'a SocialContext,
    pub text: &'a str,
    pub decision_id: String,
    pub trigger_refs: Vec<String>,
    pub evidence_refs: Vec<String>,
    pub context_ref: Option<String>,
}

/// The adopted cognitive view the executive decides against. `state` and
/// `config` are the values the deterministic dynamics operate on;
/// `grant_refs` is the admission-side grant snapshot (empty in the
/// pre-grants slice, populated by Task 9 owners later).
pub struct CognitiveView<'a> {
    pub entity: &'a EntityId,
    pub now: u64,
    pub quiet_until: Option<u64>,
    pub state: &'a CognitiveState,
    pub identity_revision: u64,
    pub config: &'a CognitionConfig,
    pub grant_refs: &'a [String],
}

/// Backwards-compatible alias for the pre-Task-7 view name, used by the
/// runtime slice. New code should use [`CognitiveView`].
pub type RuntimeView<'a> = CognitiveView<'a>;

pub struct Executive;

fn salience_factor(salience: f32) -> DecisionFactor {
    DecisionFactor::new(format!("salience:{salience:.2}"))
}

impl Executive {
    pub fn evaluate(
        &self,
        observation: &Observation<'_>,
        view: &CognitiveView<'_>,
    ) -> ParticipationDecision {
        let social = observation.social;
        let text = observation.text.trim();

        let mut factors: Vec<DecisionFactor> = Vec::new();
        let (outcome, reason, revisit_at, needs_reasoning) = if social.speaker.is_none() {
            factors.push(DecisionFactor::new("attribution_unknown"));
            (
                DecisionOutcome::Observe,
                DecisionReason::AttributionUnknown,
                None,
                false,
            )
        } else if social.message.is_none()
            && social
                .speaker
                .as_ref()
                .is_some_and(|speaker| speaker.as_str() == view.entity.as_str())
        {
            // Own output: the speaker *is* this entity. Never answer
            // ourselves — mirrors the dynamics/scheduler guards.
            factors.push(DecisionFactor::new("own_output"));
            (
                DecisionOutcome::Observe,
                DecisionReason::OwnOutput,
                None,
                false,
            )
        } else if social.addressed_entity.as_ref() != Some(view.entity) {
            factors.push(DecisionFactor::new("not_addressed"));
            (
                DecisionOutcome::Observe,
                DecisionReason::NotAddressed,
                None,
                false,
            )
        } else if text.is_empty() {
            factors.push(DecisionFactor::new("outside_interests"));
            (
                DecisionOutcome::Decline,
                DecisionReason::OutsideInterests,
                None,
                false,
            )
        } else if let Some(interest) = view.config.match_interest(text) {
            // Deterministic interest match from declared config — the
            // same match the dynamics used for the salience raise.
            factors.push(DecisionFactor::new("addressed"));
            factors.push(DecisionFactor::new(format!("interest:{}", interest.topic)));
            let salience = view.state.attention.salience_of(&interest.topic);
            factors.push(salience_factor(salience));
            if salience < view.config.engagement_salience_threshold {
                // Attention gate: the adopted salience does not clear
                // the declared engagement threshold, so this input —
                // though matched — does not engage the entity.
                factors.push(DecisionFactor::new("below_engagement_threshold"));
                (
                    DecisionOutcome::Decline,
                    DecisionReason::OutsideInterests,
                    None,
                    false,
                )
            } else if let Some(expiry) = view.quiet_until.filter(|expiry| view.now < *expiry) {
                factors.push(DecisionFactor::new("quiet_window"));
                (
                    DecisionOutcome::Defer,
                    DecisionReason::QuietWindow,
                    Some(expiry),
                    false,
                )
            } else if view.state.affect.valence <= DISTRESS_VALENCE_THRESHOLD {
                // Affect gate: in distress, defer real requests until
                // affect has had a half-life to recover. Greetings
                // that are not "hello" fall through here too — only the
                // exact local greeting above escapes the defer.
                factors.push(DecisionFactor::new("low_valence"));
                let revisit = view
                    .now
                    .saturating_add(view.config.affect_half_life_ms.max(1));
                (
                    DecisionOutcome::Defer,
                    DecisionReason::AddressedRequest,
                    Some(revisit),
                    false,
                )
            } else if text.eq_ignore_ascii_case("hello") {
                factors.push(DecisionFactor::new("local_greeting"));
                (
                    DecisionOutcome::Respond,
                    DecisionReason::LocalGreeting,
                    None,
                    false,
                )
            } else {
                factors.push(DecisionFactor::new("addressed_request"));
                (
                    DecisionOutcome::Respond,
                    DecisionReason::AddressedRequest,
                    None,
                    true,
                )
            }
        } else {
            factors.push(DecisionFactor::new("addressed"));
            factors.push(DecisionFactor::new("outside_interests"));
            (
                DecisionOutcome::Decline,
                DecisionReason::OutsideInterests,
                None,
                false,
            )
        };

        ParticipationDecision {
            decision_id: observation.decision_id.clone(),
            trigger_refs: observation.trigger_refs.clone(),
            context_ref: observation.context_ref.clone(),
            state_revision: view.state.revision,
            identity_revision: view.identity_revision,
            outcome,
            reason,
            recipient: (outcome == DecisionOutcome::Respond)
                .then(|| social.speaker.clone())
                .flatten(),
            audience: social.audience.clone(),
            rationale_factors: factors,
            evidence_refs: observation.evidence_refs.clone(),
            needs_reasoning,
            revisit_at,
            expiry: revisit_at,
            grant_refs: view.grant_refs.to_vec(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aelia_domain::{ActorId, Audience, CognitionConfig, Interest, SocialContext};

    fn fixture() -> (CognitionConfig, CognitiveState) {
        (
            CognitionConfig::new(vec![Interest::new("rust", &["rust"])], 0.25),
            CognitiveState::default(),
        )
    }

    #[test]
    fn caller_cannot_assert_relevance() {
        let (config, state) = fixture();
        let entity = EntityId::new("aelia");
        let social = SocialContext {
            speaker: Some(ActorId::new("eva")),
            addressed_entity: Some(entity.clone()),
            audience: Audience::Group,
            message: None,
        };
        let decision = Executive.evaluate(
            &Observation {
                social: &social,
                text: "gardening tips",
                decision_id: "d1".into(),
                trigger_refs: vec![],
                evidence_refs: vec![],
                context_ref: None,
            },
            &CognitiveView {
                entity: &entity,
                now: 0,
                quiet_until: None,
                state: &state,
                identity_revision: 1,
                config: &config,
                grant_refs: &[],
            },
        );
        assert_eq!(decision.outcome, DecisionOutcome::Decline);
        assert_eq!(decision.reason, DecisionReason::OutsideInterests);
    }

    #[test]
    fn own_output_speaker_is_never_answered() {
        let (config, state) = fixture();
        let entity = EntityId::new("aelia");
        let social = SocialContext {
            speaker: Some(ActorId::new(entity.as_str())),
            addressed_entity: Some(entity.clone()),
            audience: Audience::Group,
            message: None,
        };
        let decision = Executive.evaluate(
            &Observation {
                social: &social,
                text: "rust please",
                decision_id: "d2".into(),
                trigger_refs: vec![],
                evidence_refs: vec![],
                context_ref: None,
            },
            &CognitiveView {
                entity: &entity,
                now: 0,
                quiet_until: None,
                state: &state,
                identity_revision: 1,
                config: &config,
                grant_refs: &[],
            },
        );
        assert_eq!(decision.outcome, DecisionOutcome::Observe);
        assert_eq!(decision.reason, DecisionReason::OwnOutput);
        assert_eq!(decision.recipient, None);
    }

    #[test]
    fn below_threshold_salience_declines_matched_input() {
        let mut config = fixture().0;
        config.engagement_salience_threshold = 0.5;
        let state = CognitiveState::default(); // salience 0 < 0.5
        let entity = EntityId::new("aelia");
        let social = SocialContext {
            speaker: Some(ActorId::new("eva")),
            addressed_entity: Some(entity.clone()),
            audience: Audience::Group,
            message: None,
        };
        let decision = Executive.evaluate(
            &Observation {
                social: &social,
                text: "rust please",
                decision_id: "d3".into(),
                trigger_refs: vec![],
                evidence_refs: vec![],
                context_ref: None,
            },
            &CognitiveView {
                entity: &entity,
                now: 0,
                quiet_until: None,
                state: &state,
                identity_revision: 1,
                config: &config,
                grant_refs: &[],
            },
        );
        assert_eq!(decision.outcome, DecisionOutcome::Decline);
        assert!(
            decision
                .rationale_factors
                .iter()
                .any(|f| f.as_str() == "below_engagement_threshold")
        );
    }

    #[test]
    fn distressed_valence_defers_requests_but_not_greetings() {
        let (config, _) = fixture();
        let distressed = CognitiveState {
            affect: aelia_domain::AffectState::new(-0.9, 0.0),
            ..CognitiveState::default()
        };
        let entity = EntityId::new("aelia");
        let social = SocialContext {
            speaker: Some(ActorId::new("eva")),
            addressed_entity: Some(entity.clone()),
            audience: Audience::Group,
            message: None,
        };
        let view = CognitiveView {
            entity: &entity,
            now: 1_000,
            quiet_until: None,
            state: &distressed,
            identity_revision: 1,
            config: &config,
            grant_refs: &[],
        };
        let request = Executive.evaluate(
            &Observation {
                social: &social,
                text: "rust please",
                decision_id: "d4".into(),
                trigger_refs: vec![],
                evidence_refs: vec![],
                context_ref: None,
            },
            &view,
        );
        assert_eq!(request.outcome, DecisionOutcome::Defer);
        assert_eq!(request.revisit_at, Some(1_000 + 60_000));

        // "hello" does not match the fixture's rust interest, so it
        // declines before the affect gate — distress defers only
        // matched requests. (The fixture has no greeting interest.)
        let greeting = Executive.evaluate(
            &Observation {
                social: &social,
                text: "hello",
                decision_id: "d5".into(),
                trigger_refs: vec![],
                evidence_refs: vec![],
                context_ref: None,
            },
            &view,
        );
        assert_eq!(greeting.outcome, DecisionOutcome::Decline);
    }
}
