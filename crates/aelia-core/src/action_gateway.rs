use crate::perception::{IngressDecision, PerceptionPolicy};
use aelia_domain::{
    Audience, ConversationKind, DecisionOutcome, LocalReplyTarget, ParticipationDecision,
    PerceptionConfig, ReplyTarget, valid_perception_id,
};

pub fn reply_authorized(config: &PerceptionConfig, target: &ReplyTarget) -> bool {
    target.scope.is_valid()
        && valid_perception_id(target.recipient.as_str())
        && valid_perception_id(&target.reply_to_message)
        && match (&target.scope.kind, &target.audience) {
            (ConversationKind::Direct, Audience::Participant(actor)) => actor == &target.recipient,
            (ConversationKind::Group, Audience::Group) => true,
            _ => false,
        }
        && PerceptionPolicy::new(config).authorize(&target.scope)
            == IngressDecision::ObserveAndReply
}

pub fn local_reply_authorized(
    decision: &ParticipationDecision,
    target: &LocalReplyTarget,
    now: u64,
) -> bool {
    decision.outcome == DecisionOutcome::Respond
        && decision.expiry.is_some_and(|deadline| now < deadline)
        && decision.recipient.as_ref() == Some(&target.recipient)
        && decision.audience == target.audience
        && valid_perception_id(target.recipient.as_str())
        && match &target.audience {
            Audience::Group => true,
            Audience::Participant(actor) => actor == &target.recipient,
            _ => false,
        }
        && decision
            .grant_refs
            .iter()
            .any(|grant| grant == &target.terminal.grant_ref())
}
