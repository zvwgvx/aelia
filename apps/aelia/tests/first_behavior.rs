use aelia::runtime::{Engine, EngineRequest, LocalTextInput, Runtime};
use aelia_domain::{ActorId, DecisionOutcome, EntityId};

#[test]
fn direct_and_overheard_share_text_not_outcome() {
    let mut runtime = Runtime::new(EntityId::new("aelia"), FixtureEngine);
    let text = "Can you help?";
    let overheard = runtime.handle_text(LocalTextInput::group("eva", Some("max"), text));
    assert_eq!(overheard.decision.outcome, DecisionOutcome::Observe);
    assert!(overheard.task_id.is_none());
    assert!(overheard.local_output.is_none());

    let direct = runtime.handle_text(LocalTextInput::group("eva", Some("aelia"), text));
    assert_eq!(direct.decision.outcome, DecisionOutcome::Respond);
    assert_eq!(direct.decision.recipient, Some(ActorId::new("eva")));
    assert!(direct.task_id.is_some());
    assert_eq!(direct.local_output.as_deref(), Some("Mock engine draft"));
}

#[test]
fn unknown_speaker_cannot_be_assumed_to_be_the_owner() {
    let mut runtime = Runtime::new(EntityId::new("aelia"), FixtureEngine);
    let turn = runtime.handle_text(LocalTextInput::unknown_group(Some("aelia"), "Hello"));
    assert_eq!(turn.decision.outcome, DecisionOutcome::Observe);
    assert!(turn.local_output.is_none());
}

#[test]
fn quiet_window_defers_without_creating_a_task_and_rechecks_on_expiry() {
    let mut runtime = Runtime::new(EntityId::new("aelia"), FixtureEngine);
    runtime.quiet_until(50);
    let input = LocalTextInput::group("eva", Some("aelia"), "What time is it?");
    let turn = runtime.handle_text_at(input.clone(), 49);
    assert_eq!(turn.decision.outcome, DecisionOutcome::Defer);
    assert_eq!(turn.decision.revisit_at, Some(50));
    assert!(turn.task_id.is_none());
    let reconsidered = runtime.handle_text_at(input, 50);
    assert_eq!(reconsidered.decision.outcome, DecisionOutcome::Respond);
}

#[test]
fn greeting_gets_a_deterministic_local_reply_without_an_engine_task() {
    let mut runtime = Runtime::new(EntityId::new("aelia"), FixtureEngine);
    let turn = runtime.handle_text(LocalTextInput::group("eva", Some("aelia"), "hello"));
    assert_eq!(turn.decision.outcome, DecisionOutcome::Respond);
    assert_eq!(turn.local_output.as_deref(), Some("Hello."));
    assert!(turn.task_id.is_none());
}

#[test]
fn explicitly_declined_invitation_does_not_emit_a_reply() {
    let mut runtime = Runtime::new(EntityId::new("aelia"), FixtureEngine);
    let input = LocalTextInput::group("eva", Some("aelia"), "Join this topic").outside_interests();
    let turn = runtime.handle_text(input);
    assert_eq!(turn.decision.outcome, DecisionOutcome::Decline);
    assert!(turn.task_id.is_none());
    assert!(turn.local_output.is_none());
}

struct FixtureEngine;
impl Engine for FixtureEngine {
    fn execute(&mut self, request: EngineRequest) -> Result<Option<String>, String> {
        assert_eq!(request.identity, EntityId::new("aelia"));
        Ok(Some("Mock engine draft".to_owned()))
    }
}
