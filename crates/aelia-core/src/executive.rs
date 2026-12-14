use aelia_domain::{
    DecisionOutcome, DecisionReason, EntityId, ParticipationDecision, SocialContext,
};

pub struct Observation<'a> {
    pub social: &'a SocialContext,
    pub text: &'a str,
    pub relevant: bool,
}

pub struct RuntimeView<'a> {
    pub entity: &'a EntityId,
    pub now: u64,
    pub quiet_until: Option<u64>,
}

pub struct Executive;

impl Executive {
    pub fn evaluate(
        &self,
        observation: &Observation<'_>,
        view: &RuntimeView<'_>,
    ) -> ParticipationDecision {
        let social = observation.social;
        let (outcome, reason, revisit_at) = if social.speaker.is_none() {
            (
                DecisionOutcome::Observe,
                DecisionReason::AttributionUnknown,
                None,
            )
        } else if social.addressed_entity.as_ref() != Some(view.entity) {
            (DecisionOutcome::Observe, DecisionReason::NotAddressed, None)
        } else if !observation.relevant || observation.text.trim().is_empty() {
            (
                DecisionOutcome::Decline,
                DecisionReason::OutsideInterests,
                None,
            )
        } else if let Some(expiry) = view.quiet_until.filter(|expiry| view.now < *expiry) {
            (
                DecisionOutcome::Defer,
                DecisionReason::QuietWindow,
                Some(expiry),
            )
        } else if observation.text.trim().eq_ignore_ascii_case("hello") {
            (
                DecisionOutcome::Respond,
                DecisionReason::LocalGreeting,
                None,
            )
        } else {
            (
                DecisionOutcome::Respond,
                DecisionReason::AddressedRequest,
                None,
            )
        };
        ParticipationDecision {
            outcome,
            reason,
            recipient: (outcome == DecisionOutcome::Respond)
                .then(|| social.speaker.clone())
                .flatten(),
            audience: social.audience.clone(),
            needs_reasoning: reason == DecisionReason::AddressedRequest,
            revisit_at,
        }
    }
}
