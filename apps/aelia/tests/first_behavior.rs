#[path = "support/engine.rs"]
mod engine;
use aelia::runtime::controller::{Controller, ControllerConfig, TickOutcome};
use aelia_domain::{ActorId, DecisionOutcome, DecisionReason, EntityId};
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
fn deferred_reasoning_preserves_the_original_explicit_deadline() {
    let mut controller = controller();
    controller.set_quiet_until(50);
    let turn = controller
        .ingest_local_text(
            Some("eva"),
            Some("aelia"),
            "Can you explain this?",
            "bounded",
            Some(900),
            || 49,
        )
        .unwrap();
    assert_eq!(turn.decision.outcome, DecisionOutcome::Defer);
    assert!(turn.task_id.is_none());
    assert_eq!(controller.tick(50), TickOutcome::Responded);
    let resumed = controller.take_tick_turn().unwrap();
    let task = controller
        .store()
        .task(resumed.task_id.unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(task.deadline, 900);
    assert_eq!(resumed.local_output.as_deref(), Some("Mock engine draft"));
}

#[test]
fn expired_explicit_deadline_or_text_ttl_does_not_admit_reasoning() {
    for (deadline, due) in [(Some(50), 50), (None, 300_001)] {
        let mut controller = controller();
        controller.set_quiet_until(due);
        let turn = controller
            .ingest_local_text(
                Some("eva"),
                Some("aelia"),
                "Can you explain this?",
                "expired",
                deadline,
                || 1,
            )
            .unwrap();
        assert_eq!(turn.decision.outcome, DecisionOutcome::Defer);
        assert!(turn.task_id.is_none());
        assert_eq!(controller.tick(due), TickOutcome::Deferred);
        let closed = controller.take_tick_turn().unwrap();
        assert_eq!(closed.decision.outcome, DecisionOutcome::Decline);
        assert_eq!(closed.decision.reason, DecisionReason::VolatileInputLost);
        assert_eq!(closed.decision.trigger_refs, [turn.decision.decision_id]);
        assert!(closed.task_id.is_none() && closed.local_output.is_none());
        assert!(controller.pending_defer().unwrap().is_none());
    }
}

#[test]
fn a_second_deferral_does_not_refresh_the_original_text_ttl() {
    let mut controller = controller();
    controller.set_quiet_until(50);
    let turn = controller
        .ingest_local_text(
            Some("eva"),
            Some("aelia"),
            "Can you explain this?",
            "repeated",
            None,
            || 1,
        )
        .unwrap();
    controller.set_quiet_until(300_001);
    assert_eq!(controller.tick(50), TickOutcome::Deferred);
    let rescheduled = controller.take_tick_turn().unwrap();
    assert_eq!(rescheduled.decision.outcome, DecisionOutcome::Defer);
    assert_eq!(
        rescheduled.decision.trigger_refs,
        [turn.decision.decision_id]
    );
    assert_eq!(rescheduled.decision.revisit_at, Some(300_001));
    assert!(rescheduled.task_id.is_none());
    assert_eq!(controller.tick(300_001), TickOutcome::Deferred);
    let closed = controller.take_tick_turn().unwrap();
    assert_eq!(closed.decision.outcome, DecisionOutcome::Decline);
    assert_eq!(closed.decision.reason, DecisionReason::VolatileInputLost);
    assert!(closed.task_id.is_none() && closed.local_output.is_none());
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
fn unfamiliar_topic_is_not_an_explicit_decline() {
    let mut controller = controller();
    let turn = controller
        .ingest_text("eva", Some("aelia"), "gardening tips", 1, "off-topic")
        .unwrap();
    assert_eq!(turn.decision.outcome, DecisionOutcome::Respond);
    assert_eq!(turn.decision.recipient, Some(ActorId::new("eva")));
    assert!(turn.task_id.is_some());
    assert_eq!(turn.local_output.as_deref(), Some("Mock engine draft"));
}

fn respond(request: &EngineRequest) -> Result<EngineResult, ProviderError> {
    Ok(engine::complete(request, "Mock engine draft"))
}
