#[path = "support/engine.rs"]
mod engine;
use aelia::runtime::controller::{Controller, ControllerConfig, TickOutcome};
use aelia_domain::{ActorId, DecisionOutcome, EntityId};
use aelia_domain::{EngineRequest, EngineResult, ProviderError};
use aelia_infra::storage::SqliteStore;

fn controller() -> Controller<impl aelia_domain::EnginePort> {
    let entity = EntityId::new("aelia");
    let store = SqliteStore::in_memory(&entity).unwrap();
    Controller::boot(
        ControllerConfig::new(entity, 1_000),
        store,
        engine::Fixture(respond),
    )
    .unwrap()
}

#[test]
fn direct_and_overheard_share_text_not_outcome() {
    let mut controller = controller();
    let text = "Can you help?";
    let overheard = controller
        .ingest_text("eva", Some("max"), text, 1, "overheard")
        .unwrap();
    assert_eq!(overheard.decision.outcome, DecisionOutcome::Observe);
    assert!(overheard.task_id.is_none());
    assert!(overheard.local_output.is_none());

    let direct = controller
        .ingest_text("eva", Some("aelia"), text, 2, "direct")
        .unwrap();
    assert_eq!(direct.decision.outcome, DecisionOutcome::Respond);
    assert_eq!(direct.decision.recipient, Some(ActorId::new("eva")));
    assert!(direct.task_id.is_some());
    assert_eq!(direct.local_output.as_deref(), Some("Mock engine draft"));
}

#[test]
fn unknown_speaker_cannot_be_assumed_to_be_the_owner() {
    let mut controller = controller();
    let turn = controller
        .ingest_local_text(None, Some("aelia"), "Hello", "unknown", None, || 1)
        .unwrap();
    assert_eq!(turn.decision.outcome, DecisionOutcome::Observe);
    assert!(turn.local_output.is_none());
}

#[test]
fn quiet_window_defers_without_creating_a_task_and_rechecks_on_expiry() {
    let mut controller = controller();
    controller.set_quiet_until(50);
    let turn = controller
        .ingest_text("eva", Some("aelia"), "What time is it?", 49, "quiet")
        .unwrap();
    assert_eq!(turn.decision.outcome, DecisionOutcome::Defer);
    assert_eq!(turn.decision.revisit_at, Some(50));
    assert!(turn.task_id.is_none());
    assert_eq!(controller.tick(50), TickOutcome::Responded);
    let reconsidered = controller.take_tick_turn().unwrap();
    assert_eq!(reconsidered.decision.outcome, DecisionOutcome::Respond);
    assert_ne!(reconsidered.decision.decision_id, turn.decision.decision_id);
    assert!(controller.pending_defer().unwrap().is_none());
}

#[test]
fn greeting_gets_a_deterministic_local_reply_without_an_engine_task() {
    let mut controller = controller();
    let turn = controller
        .ingest_text("eva", Some("aelia"), "hello", 1, "hello")
        .unwrap();
    assert_eq!(turn.decision.outcome, DecisionOutcome::Respond);
    assert_eq!(turn.local_output.as_deref(), Some("Hello."));
    assert!(turn.task_id.is_none());
}

#[test]
fn explicitly_declined_invitation_does_not_emit_a_reply() {
    let mut controller = controller();
    let turn = controller
        .ingest_text("eva", Some("aelia"), "gardening tips", 1, "off-topic")
        .unwrap();
    assert_eq!(turn.decision.outcome, DecisionOutcome::Decline);
    assert!(turn.task_id.is_none());
    assert!(turn.local_output.is_none());
}

fn respond(request: &EngineRequest) -> Result<EngineResult, ProviderError> {
    Ok(engine::complete(request, "Mock engine draft"))
}
