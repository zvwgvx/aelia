#![forbid(unsafe_code)]

//! Participation admission (Task 7 rewrite + freeze-audit fixes).
//!
//! `Executive::evaluate` reads a [`CognitiveView`] — adopted cognitive
//! state, declared cognition config, identity revision and grant
//! references. Interests describe attention, not eligibility for dialogue.
//! Known, addressed text can enter reasoning after the attribution, quiet
//! window and affect checks. Unaddressed speech and own output cannot.
//!
//! Every decision carries `decision_id`, `trigger_refs`, `evidence_refs`,
//! adopted `state_revision`, `identity_revision`, rationale factors and
//! `grant_refs` (copied from the view — admission is where grants are
//! consulted; the scheduler never sees them).

pub mod goals;
pub mod scheduler;

use aelia_domain::{
    AttentionScope, CognitionConfig, CognitiveState, DecisionFactor, DecisionOutcome,
    DecisionReason, EntityId, ParticipationDecision, SocialContext,
};

/// Valence at or below which addressed reasoning is deferred until affect recovers.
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

#[derive(Clone, Copy, Debug, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SocialMeaning {
    Greeting,
    Conversation,
    Request,
    Observation,
    Boundary,
}

impl SocialMeaning {
    pub const fn factor(self) -> &'static str {
        match self {
            Self::Greeting => "semantic:greeting",
            Self::Conversation => "semantic:conversation",
            Self::Request => "semantic:request",
            Self::Observation => "semantic:observation",
            Self::Boundary => "semantic:boundary",
        }
    }
}

impl Executive {
    pub fn select_follow_up(
        &self,
        assessment: &crate::cognition::decision::Assessment,
        adopted: &CognitiveState,
        config: &CognitionConfig,
        scope: &AttentionScope,
    ) -> Option<goals::FollowUpPlan> {
        use goals::{FollowUpAdvice, FollowUpCandidate, FollowUpPlan, FollowUpReview};
        let (candidate, advice) = assessment.follow_up?;
        match candidate {
            FollowUpCandidate::Form if advice == FollowUpAdvice::Track => {
                let (topic, priority) = assessment.topic.as_ref()?;
                let attention = adopted.attention_for(scope)?;
                let salience = attention.salience_of(topic);
                if *priority != aelia_domain::TopicPriority::Substantive
                    || !config
                        .interests
                        .iter()
                        .any(|interest| &interest.topic == topic)
                    || attention.focus_topic.as_ref() != Some(topic)
                    || salience < config.engagement_salience_threshold
                {
                    return None;
                }
                Some(FollowUpPlan::Form {
                    topic: topic.clone(),
                    priority: (salience * 100.0).round() as u8,
                })
            }
            FollowUpCandidate::Review {
                opening_sequence,
                revision,
                state,
            } => {
                let action = FollowUpReview::select(state, advice)?;
                Some(FollowUpPlan::Review {
                    opening_sequence,
                    revision,
                    action,
                })
            }
            _ => None,
        }
    }

    pub fn resolve_social(
        &self,
        admitted: &ParticipationDecision,
        meaning: SocialMeaning,
    ) -> Option<ParticipationDecision> {
        if admitted.outcome != DecisionOutcome::Respond || !admitted.needs_reasoning {
            return None;
        }
        let mut decision = admitted.clone();
        match meaning {
            SocialMeaning::Observation => {
                decision.outcome = DecisionOutcome::Observe;
                decision.reason = DecisionReason::SemanticObservation;
            }
            SocialMeaning::Boundary => {
                decision.outcome = DecisionOutcome::Decline;
                decision.reason = DecisionReason::SemanticDecline;
            }
            _ => return Some(decision),
        }
        decision
            .rationale_factors
            .push(DecisionFactor::new(meaning.factor()));
        decision.recipient = None;
        decision.expiry = None;
        decision.grant_refs.clear();
        Some(decision)
    }

    pub fn assessed_social_context(
        &self,
        social: &SocialContext,
        entity: &EntityId,
        assessment: Option<&crate::cognition::decision::Assessment>,
    ) -> SocialContext {
        let mut effective = social.clone();
        if effective.addressed_entity.is_none()
            && assessment.is_some_and(|signal| {
                signal.addressing == "entity"
                    || (signal.addressing == "group"
                        && social.audience == aelia_domain::Audience::Group)
            })
        {
            effective.addressed_entity = Some(entity.clone());
        }
        effective
    }

    pub fn apply_relationship(
        &self,
        decision: &mut ParticipationDecision,
        context: &crate::perception::RelationshipContext,
    ) {
        decision
            .rationale_factors
            .push(DecisionFactor::new("scoped-acknowledged-exchange"));
        decision
            .evidence_refs
            .push(format!("event:{}", context.evidence_sequence()));
    }

    pub fn annotate_social_history(
        &self,
        decision: &mut ParticipationDecision,
        relationship: &crate::state::social::RelationshipView,
    ) {
        decision.rationale_factors.push(DecisionFactor::new(
            if relationship.recurring_direct_contact() {
                "scoped-recurring-contact"
            } else {
                "scoped-observed-contact"
            },
        ));
        decision
            .evidence_refs
            .push(format!("event:{}", relationship.latest_evidence));
    }

    pub fn can_apply_quiet_persona(
        &self,
        decision: &ParticipationDecision,
        original: &SocialContext,
        assessment: &crate::cognition::decision::Assessment,
    ) -> bool {
        decision.outcome == DecisionOutcome::Respond
            && original.addressed_entity.is_none()
            && original.audience == aelia_domain::Audience::Group
            && assessment.addressing == "group"
    }

    pub fn apply_persona(
        &self,
        decision: &mut ParticipationDecision,
        original: &SocialContext,
        assessment: &crate::cognition::decision::Assessment,
        persona: &crate::identity::PersonaView<'_>,
    ) {
        if !self.can_apply_quiet_persona(decision, original, assessment) || !persona.prefers_quiet()
        {
            return;
        }
        decision.outcome = DecisionOutcome::Observe;
        decision.reason = DecisionReason::SemanticObservation;
        decision.recipient = None;
        decision.needs_reasoning = false;
        decision.revisit_at = None;
        decision.expiry = None;
        decision.grant_refs.clear();
        decision
            .rationale_factors
            .push(DecisionFactor::new("persona-quiet-open-invitation"));
    }

    pub fn apply_assessment(
        &self,
        decision: &mut ParticipationDecision,
        social: &aelia_domain::SocialContext,
        assessment: &crate::cognition::decision::Assessment,
        entity: &EntityId,
        busy: bool,
        now: u64,
    ) {
        decision
            .rationale_factors
            .extend(assessment.evidence.iter().cloned().map(DecisionFactor::new));
        if social.speaker.is_none()
            || matches!(
                decision.reason,
                DecisionReason::OwnOutput | DecisionReason::ContentUnavailable
            )
        {
            return;
        }
        let mut outcome = if assessment.explicit_silence {
            DecisionOutcome::Observe
        } else if assessment.participation == DecisionOutcome::Observe
            && assessment.expects_reply
            && social.addressed_entity.as_ref() == Some(entity)
            && matches!(
                social.audience,
                aelia_domain::Audience::Group | aelia_domain::Audience::Participant(_)
            )
        {
            decision
                .rationale_factors
                .push(DecisionFactor::new("cds-addressed-reply-expected"));
            DecisionOutcome::Respond
        } else {
            assessment.participation
        };
        if matches!(outcome, DecisionOutcome::Respond | DecisionOutcome::Defer) {
            if decision.reason == DecisionReason::NotAddressed {
                return;
            }
            if decision.outcome == DecisionOutcome::Defer {
                return;
            }
            if busy {
                outcome = DecisionOutcome::Defer;
            }
        }
        decision.outcome = outcome;
        decision.reason = match outcome {
            DecisionOutcome::Respond => DecisionReason::AddressedRequest,
            DecisionOutcome::Decline => DecisionReason::SemanticDecline,
            DecisionOutcome::Defer => DecisionReason::SemanticDefer,
            DecisionOutcome::Observe if assessment.explicit_silence => {
                DecisionReason::ExplicitSilence
            }
            _ => DecisionReason::SemanticObservation,
        };
        decision.recipient = (outcome == DecisionOutcome::Respond)
            .then(|| social.speaker.clone())
            .flatten();
        decision.needs_reasoning = outcome == DecisionOutcome::Respond;
        decision.revisit_at =
            (outcome == DecisionOutcome::Defer).then(|| now.saturating_add(1_000));
        decision.expiry = decision.revisit_at;
    }

    pub fn evaluate(
        &self,
        observation: &Observation<'_>,
        view: &CognitiveView<'_>,
    ) -> ParticipationDecision {
        let social = observation.social;
        let scope = AttentionScope::for_conversation(
            social.message.as_ref().map(|message| &message.scope),
            &social.audience,
        );
        self.evaluate_in_scope(observation, view, &scope)
    }

    pub fn evaluate_in_scope(
        &self,
        observation: &Observation<'_>,
        view: &CognitiveView<'_>,
        scope: &AttentionScope,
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
            factors.push(DecisionFactor::new("no_new_text"));
            (
                DecisionOutcome::Observe,
                DecisionReason::ContentUnavailable,
                None,
                false,
            )
        } else {
            factors.push(DecisionFactor::new("addressed"));
            let attention = view.state.attention_for(scope);
            if let Some(attention) = attention
                && let Some(focus) = &attention.focus_topic
            {
                let salience = attention.salience_of(focus);
                factors.push(DecisionFactor::new(format!(
                    "current_focus_salience:{salience:.2}"
                )));
            }
            if let Some(interest) = view.config.match_interest(text) {
                factors.push(DecisionFactor::new(format!("interest:{}", interest.topic)));
                let salience =
                    attention.map_or(0.0, |attention| attention.salience_of(&interest.topic));
                factors.push(salience_factor(salience));
                if salience < view.config.engagement_salience_threshold {
                    factors.push(DecisionFactor::new("below_engagement_threshold"));
                }
            }
            if let Some(expiry) = view.quiet_until.filter(|expiry| view.now < *expiry) {
                factors.push(DecisionFactor::new("quiet_window"));
                (
                    DecisionOutcome::Defer,
                    DecisionReason::QuietWindow,
                    Some(expiry),
                    false,
                )
            } else if view.state.affect.valence <= DISTRESS_VALENCE_THRESHOLD {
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
            } else {
                factors.push(DecisionFactor::new("addressed_interaction"));
                (
                    DecisionOutcome::Respond,
                    DecisionReason::AddressedRequest,
                    None,
                    true,
                )
            }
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
    fn semantic_invitation_respects_explicit_target_quiet_and_silence() {
        let (config, state) = fixture();
        let entity = EntityId::new("aelia");
        let speaker = ActorId::new("participant");
        let mut assessment = crate::cognition::decision::Assessment {
            participation: DecisionOutcome::Respond,
            explicit_silence: false,
            expects_reply: false,
            addressing: "group".into(),
            relevance: 2.0,
            deep_reasoning: false,
            retrieval: false,
            significance: 1.0,
            affect: None,
            topic: None,
            follow_up: None,
            evidence: vec!["cds-request:synthetic".into()],
        };
        let run = |target, quiet, busy, assessment: &crate::cognition::decision::Assessment| {
            let social = SocialContext {
                speaker: Some(speaker.clone()),
                addressed_entity: target,
                audience: Audience::Group,
                message: None,
            };
            let effective = Executive.assessed_social_context(&social, &entity, Some(assessment));
            let mut decision = Executive.evaluate(
                &Observation {
                    social: &effective,
                    text: "May someone help?",
                    decision_id: "decision:1".into(),
                    trigger_refs: vec![],
                    evidence_refs: vec![],
                    context_ref: None,
                },
                &CognitiveView {
                    entity: &entity,
                    state: &state,
                    identity_revision: 1,
                    config: &config,
                    now: 1,
                    quiet_until: quiet,
                    grant_refs: &[],
                },
            );
            Executive.apply_assessment(&mut decision, &social, assessment, &entity, busy, 1);
            decision
        };
        let group = run(None, None, false, &assessment);
        assert_eq!(group.outcome, DecisionOutcome::Respond);
        assert_eq!(group.recipient, Some(speaker.clone()));
        let other = run(Some(EntityId::new("other")), None, false, &assessment);
        assert_eq!(other.outcome, DecisionOutcome::Observe);
        assert!(!other.needs_reasoning);
        let quiet = run(None, Some(100), false, &assessment);
        assert_eq!(quiet.outcome, DecisionOutcome::Defer);
        assert_eq!(quiet.reason, DecisionReason::QuietWindow);
        let busy = run(None, None, true, &assessment);
        assert_eq!(busy.reason, DecisionReason::SemanticDefer);
        assert!(!busy.needs_reasoning);
        assessment.participation = DecisionOutcome::Observe;
        assessment.expects_reply = true;
        let addressed = run(Some(entity.clone()), None, false, &assessment);
        assert_eq!(addressed.outcome, DecisionOutcome::Respond);
        assert_eq!(addressed.recipient.as_ref(), Some(&speaker));
        assert_eq!(addressed.audience, Audience::Group);
        for target in [None, Some(EntityId::new("other"))] {
            assert_eq!(
                run(target, None, false, &assessment).outcome,
                DecisionOutcome::Observe
            );
        }
        assert_eq!(
            run(Some(entity.clone()), Some(100), false, &assessment).reason,
            DecisionReason::QuietWindow
        );
        assert_eq!(
            run(Some(entity.clone()), None, true, &assessment).outcome,
            DecisionOutcome::Defer
        );
        assessment.expects_reply = false;
        assert_eq!(
            run(Some(entity.clone()), None, false, &assessment).outcome,
            DecisionOutcome::Observe
        );
        assessment.participation = DecisionOutcome::Respond;
        assessment.explicit_silence = true;
        let silence = run(Some(entity.clone()), Some(100), true, &assessment);
        assert_eq!(silence.reason, DecisionReason::ExplicitSilence);
        assert_eq!(silence.revisit_at, None);
        assert_eq!(silence.recipient, None);
    }

    #[test]
    fn addressed_input_needs_reasoning_without_an_interest_match() {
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
        assert_eq!(decision.outcome, DecisionOutcome::Respond);
        assert!(decision.needs_reasoning);
        assert!(
            !decision
                .rationale_factors
                .iter()
                .any(|f| f.as_str().starts_with("interest:"))
        );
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
    fn below_threshold_salience_informs_but_does_not_veto_admission() {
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
        assert_eq!(decision.outcome, DecisionOutcome::Respond);
        assert!(decision.needs_reasoning);
        assert!(
            decision
                .rationale_factors
                .iter()
                .any(|f| f.as_str() == "below_engagement_threshold")
        );
    }

    #[test]
    fn distressed_valence_can_defer_addressed_input_independent_of_interest() {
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
        assert_eq!(greeting.outcome, DecisionOutcome::Defer);
        assert_eq!(greeting.revisit_at, request.revisit_at);
        assert!(
            Executive
                .resolve_social(&greeting, SocialMeaning::Greeting)
                .is_none()
        );
    }
}
