mod support;

#[path = "support/engine.rs"]
mod engine;
use aelia::runtime::controller::{Controller, ControllerConfig, TickOutcome};
use aelia_domain::{DecisionOutcome, EntityId};
use aelia_infra::storage::SqliteStore;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
struct CountingEngine {
    calls: Arc<AtomicUsize>,
    outputs: Arc<Mutex<Vec<String>>>,
}

impl CountingEngine {
    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl aelia_domain::EnginePort for CountingEngine {
    fn capabilities(&self) -> aelia_domain::EngineCapabilities {
        engine::contract_capabilities()
    }
    fn execute(
        &mut self,
        request: &aelia_domain::EngineRequest,
    ) -> Result<aelia_domain::EngineResult, aelia_domain::ProviderError> {
        assert!(
            request
                .system_prompt
                .as_ref()
                .is_some_and(|text| text.contains("Identity:\n"))
        );
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.outputs.lock().unwrap().push(request.prompt.clone());
        Ok(engine::complete(request, "fixture reply"))
    }
    fn cancel(
        &mut self,
        _: aelia_domain::AttemptRef,
    ) -> Result<aelia_domain::EngineCancelStatus, aelia_domain::ProviderError> {
        Ok(aelia_domain::EngineCancelStatus::NoPerTurnCancel)
    }
    fn health(&self) -> Result<aelia_domain::EngineHealth, aelia_domain::ProviderError> {
        Ok(aelia_domain::EngineHealth::Ready)
    }
}

fn controller_with(dir: &tempfile::TempDir, engine: CountingEngine) -> Controller<CountingEngine> {
    let entity = EntityId::new("aelia");
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    Controller::boot(ControllerConfig::new(entity, 1_000), store, engine).unwrap()
}

#[test]
fn controller_uses_configured_scheduler_policy_for_adoption() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let mut cognition = aelia::runtime::controller::default_cognition_config();
    cognition.scheduler_quota = 12;
    cognition.scheduler_max_depth = 10;
    cognition.scheduler_cooldown_ms = 5;
    cognition.quota_window_ms = 1_000;
    cognition.intention_ttl_ms = 7;
    let config = ControllerConfig::new(entity, 1_000).with_cognition(cognition);
    let mut controller = Controller::boot(config, store, CountingEngine::default()).unwrap();
    for step in 0..10 {
        controller
            .ingest_text(
                "eva",
                Some("aelia"),
                "rust please",
                10 + step * 5,
                &format!("turn-{step}"),
            )
            .unwrap();
    }
    let state = controller.current_state().unwrap();
    assert_eq!(state.scheduler.depth, 10);
    assert_eq!(state.scheduler.quota_remaining, 2);
}

#[test]
fn intentional_silence_persists_decision_without_engine_call() {
    let dir = support::private_temp();
    let engine = CountingEngine::default();
    let expected_calls = engine.clone();
    let mut controller = controller_with(&dir, engine);

    let outcome = controller
        .ingest_text("eva", Some("someone-else"), "rust please", 10, "turn-1")
        .unwrap();

    assert_eq!(outcome.decision.outcome, DecisionOutcome::Observe);
    assert_eq!(expected_calls.call_count(), 0);
    let record = controller
        .store()
        .participation(&outcome.decision.decision_id)
        .unwrap()
        .unwrap();
    assert_eq!(record.sequence, outcome.sequence);
    assert_eq!(record.decision, outcome.decision);
    assert!(record.message.is_none());
}

#[test]
fn addressed_dialogue_calls_engine_without_an_interest_match() {
    let dir = support::private_temp();
    let engine = CountingEngine::default();
    let expected_calls = engine.clone();
    let mut controller = controller_with(&dir, engine);

    let outcome = controller
        .ingest_text("eva", Some("aelia"), "gardening tips please", 10, "turn-1")
        .unwrap();

    assert_eq!(outcome.decision.outcome, DecisionOutcome::Respond);
    assert!(outcome.decision.needs_reasoning);
    assert_eq!(outcome.local_output.as_deref(), Some("fixture reply"));
    assert_eq!(expected_calls.call_count(), 1);
}

#[test]
fn semantic_dialogue_settles_only_typed_fenced_proposals() {
    use aelia::runtime::controller::LocalTurnStatus;
    use aelia_domain::{DecisionReason, EngineRequest, TaskState};

    for (draft, status, decision, reason, reply, state) in [
        (
            r#"{"meaning":"observation","reply":null}"#,
            LocalTurnStatus::EngineNoOutput,
            DecisionOutcome::Observe,
            DecisionReason::SemanticObservation,
            None,
            TaskState::Succeeded,
        ),
        (
            r#"{"meaning":"boundary","reply":null}"#,
            LocalTurnStatus::EngineNoOutput,
            DecisionOutcome::Decline,
            DecisionReason::SemanticDecline,
            None,
            TaskState::Succeeded,
        ),
        (
            r#"{"meaning":"greeting","reply":"Chào bạn."}"#,
            LocalTurnStatus::EngineReply,
            DecisionOutcome::Respond,
            DecisionReason::AddressedRequest,
            Some("Chào bạn."),
            TaskState::Succeeded,
        ),
        (
            r#"{"meaning":"observation","reply":"not silent"}"#,
            LocalTurnStatus::Failed,
            DecisionOutcome::Respond,
            DecisionReason::AddressedRequest,
            None,
            TaskState::Failed,
        ),
        (
            r#"{"meaning":"conversation","reply":"not authorized","recipient":"elsewhere"}"#,
            LocalTurnStatus::Failed,
            DecisionOutcome::Respond,
            DecisionReason::AddressedRequest,
            None,
            TaskState::Failed,
        ),
    ] {
        let dir = support::private_temp();
        let entity = EntityId::new("aelia");
        let store = SqliteStore::open(dir.path(), &entity).unwrap();
        let mut config = ControllerConfig::new(entity, 1_000);
        config.semantic_dialogue = true;
        let mut controller = Controller::boot(
            config,
            store,
            engine::Fixture(|request: &EngineRequest| {
                assert!(
                    request
                        .system_prompt
                        .as_ref()
                        .unwrap()
                        .contains("keys meaning and reply")
                );
                Ok(engine::complete(request, draft))
            }),
        )
        .unwrap();
        let turn = controller
            .ingest_text(
                "eva",
                Some("aelia"),
                "Bạn có khỏe không?",
                10,
                "semantic-turn",
            )
            .unwrap();
        assert_eq!(turn.status, status);
        assert_eq!(turn.decision.outcome, decision);
        assert_eq!(turn.decision.reason, reason);
        assert_eq!(turn.local_output.as_deref(), reply);
        assert_eq!(turn.engine_error.is_some(), state == TaskState::Failed);
        assert!(turn.presentation.is_none());
        let task = controller
            .store()
            .task(turn.task_id.unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(task.state, state);
        let record = controller
            .store()
            .participation(&turn.decision.decision_id)
            .unwrap()
            .unwrap();
        assert_eq!(record.decision, turn.decision);
        assert_eq!(record.sequence, turn.sequence);
        if decision != DecisionOutcome::Respond {
            assert_eq!(turn.decision.trigger_refs, [task.decision]);
            assert!(turn.decision.recipient.is_none());
            assert!(turn.decision.grant_refs.is_empty());
        }
    }
}

#[test]
fn addressed_topic_shifts_attention_and_restart_preserves_focus() {
    let dir = support::private_temp();
    let engine = CountingEngine::default();
    let mut controller = controller_with(&dir, engine);

    let outcome = controller
        .ingest_text("eva", Some("aelia"), "rust please", 10, "turn-1")
        .unwrap();
    assert_eq!(outcome.decision.outcome, DecisionOutcome::Respond);
    drop(controller);

    let entity = EntityId::new("aelia");
    let reopened_store = SqliteStore::open(dir.path(), &entity).unwrap();
    let restarted = Controller::boot(
        ControllerConfig::new(entity, 1_000),
        reopened_store,
        CountingEngine::default(),
    )
    .unwrap();
    assert_eq!(
        restarted
            .current_state()
            .unwrap()
            .attention
            .focus_topic
            .as_deref(),
        Some("rust")
    );
}

#[test]
fn overheard_does_not_capture_focus_or_call_engine() {
    let dir = support::private_temp();
    let engine = CountingEngine::default();
    let expected_calls = engine.clone();
    let mut controller = controller_with(&dir, engine);

    let outcome = controller
        .ingest_text("eva", Some("someone-else"), "rust please", 10, "turn-1")
        .unwrap();

    assert_eq!(outcome.decision.outcome, DecisionOutcome::Observe);
    assert_eq!(expected_calls.call_count(), 0);
    assert_eq!(
        controller.current_state().unwrap().attention.focus_topic,
        None
    );
    assert!(
        controller
            .current_state()
            .unwrap()
            .attention
            .salience_of("rust")
            > 0.0
    );
}

#[test]
fn own_output_forms_no_intention_and_no_engine_call() {
    let dir = support::private_temp();
    let engine = CountingEngine::default();
    let expected_calls = engine.clone();
    let mut controller = controller_with(&dir, engine);

    let outcome = controller
        .ingest_text("aelia", Some("aelia"), "rust rust rust", 10, "turn-own")
        .unwrap();

    assert_eq!(outcome.decision.outcome, DecisionOutcome::Observe);
    assert_eq!(expected_calls.call_count(), 0);
    assert_eq!(
        controller
            .current_state()
            .unwrap()
            .attention
            .salience_of("rust"),
        0.0
    );
    assert_eq!(
        controller.current_state().unwrap().attention.focus_topic,
        None
    );
}

#[test]
fn timer_tick_forms_one_bounded_intention_and_restart_preserves_cooldown() {
    let dir = support::private_temp();
    let engine = CountingEngine::default();
    let mut controller = controller_with(&dir, engine);

    assert_eq!(controller.tick(10), TickOutcome::Idle);
    let mut store = controller.into_store();
    store
        .goal_command(
            "pending",
            0,
            aelia_core::executive::goals::GoalCommand::Propose,
        )
        .unwrap();
    let mut controller = Controller::boot(
        ControllerConfig::new(EntityId::new("aelia"), 1_000),
        store,
        CountingEngine::default(),
    )
    .unwrap();
    assert_eq!(controller.tick(10), TickOutcome::Acted);
    assert_eq!(
        controller.last_decision().unwrap().outcome,
        DecisionOutcome::Act
    );
    assert_eq!(controller.tick(10), TickOutcome::Idle);
    drop(controller);

    let entity = EntityId::new("aelia");
    let reopened_store = SqliteStore::open(dir.path(), &entity).unwrap();
    let mut restarted = Controller::boot(
        ControllerConfig::new(entity, 1_000),
        reopened_store,
        CountingEngine::default(),
    )
    .unwrap();
    let scheduler = restarted.current_state().unwrap().scheduler;
    assert_eq!(scheduler.depth, 1);
    assert_eq!(scheduler.last_formed_at, Some(10));
    assert_eq!(restarted.tick(11), TickOutcome::Idle);
    assert_eq!(restarted.current_state().unwrap().scheduler, scheduler);
}

#[test]
fn tick_applies_decay_and_reports_if_state_changed() {
    let dir = support::private_temp();
    let mut controller = controller_with(&dir, CountingEngine::default());
    controller
        .ingest_text("eva", Some("aelia"), "rust please", 10, "turn-1")
        .unwrap();
    let before = controller.current_state().unwrap();
    assert!(before.attention.salience_of("rust") > 0.0);

    let outcome = controller.tick(70_010);

    assert_ne!(
        outcome,
        TickOutcome::Idle,
        "elapsed decay must be observable"
    );
    let after = controller.current_state().unwrap();
    assert!(
        after.attention.salience_of("rust") < before.attention.salience_of("rust"),
        "tick must decay adopted salience"
    );
}

#[test]
fn insignificant_attention_finishes_decaying_and_stays_idle_after_restart() {
    let dir = support::private_temp();
    let engine = CountingEngine::default();
    let mut controller = controller_with(&dir, engine.clone());
    controller
        .ingest_text("eva", Some("aelia"), "rust please", 10, "attention")
        .unwrap();
    assert!(
        controller
            .current_state()
            .unwrap()
            .attention
            .salience_of("rust")
            > 0.0
    );
    assert_eq!(controller.tick(600_010), TickOutcome::Observed);
    assert!(
        controller
            .current_state()
            .unwrap()
            .attention
            .salience
            .is_empty()
    );
    let head = controller.store().head().unwrap();
    assert_eq!(controller.tick(601_010), TickOutcome::Idle);
    assert_eq!(controller.store().head().unwrap(), head);
    let calls = engine.call_count();
    drop(controller);
    let mut restarted = controller_with(&dir, engine.clone());
    assert_eq!(restarted.tick(602_010), TickOutcome::Idle);
    assert_eq!(restarted.store().head().unwrap(), head);
    assert_eq!(engine.call_count(), calls);
}

#[test]
fn tick_at_same_instant_is_idle_and_does_not_call_engine() {
    let dir = support::private_temp();
    let engine = CountingEngine::default();
    let expected_calls = engine.clone();
    let mut controller = controller_with(&dir, engine);

    assert_eq!(controller.tick(10), TickOutcome::Idle);
    assert_eq!(expected_calls.call_count(), 0);
}

#[test]
fn paused_controller_blocks_admission_without_engine_call() {
    let dir = support::private_temp();
    let engine = CountingEngine::default();
    let expected_calls = engine.clone();
    let mut controller = controller_with(&dir, engine);
    controller.pause().unwrap();

    let result = controller.ingest_text("eva", Some("aelia"), "rust please", 10, "turn-paused");

    assert!(result.is_err());
    assert_eq!(expected_calls.call_count(), 0);
}

#[test]
fn pause_and_defer_survive_restart_without_replaying_volatile_text() {
    let dir = support::private_temp();
    let mut controller = controller_with(&dir, CountingEngine::default());
    controller.set_quiet_until(500);
    let deferred = controller
        .ingest_text(
            "eva",
            Some("aelia"),
            "rust hidden-context-marker",
            10,
            "pending-quiet",
        )
        .unwrap();
    assert_eq!(deferred.decision.outcome, DecisionOutcome::Defer);
    controller.pause().unwrap();
    drop(controller);

    let engine = CountingEngine::default();
    let mut controller = controller_with(&dir, engine.clone());
    assert_eq!(controller.health(), "paused");
    assert_eq!(controller.tick(500), TickOutcome::Degraded);
    assert_eq!(
        controller.pending_defer().unwrap().unwrap().decision,
        deferred.decision
    );
    controller.resume().unwrap();
    assert_eq!(controller.tick(500), TickOutcome::Deferred);
    let outcome = controller.take_tick_turn().unwrap();
    assert_eq!(
        outcome.decision.reason,
        aelia_domain::DecisionReason::VolatileInputLost
    );
    assert_eq!(
        outcome.decision.trigger_refs,
        vec![deferred.decision.decision_id]
    );
    assert_eq!(engine.call_count(), 0);
    assert!(controller.pending_defer().unwrap().is_none());
    assert_eq!(
        controller.store().read_retained(outcome.sequence).unwrap(),
        None
    );
}

#[test]
fn binary_local_text_with_state_dir_adopts_state_through_controller() {
    let dir = support::private_temp();
    let state_dir = dir.path().join("state").to_string_lossy().into_owned();
    let _service = support::TestService::start(std::path::Path::new(&state_dir), None);
    let run = |address| {
        std::process::Command::new(env!("CARGO_BIN_EXE_aelia"))
            .env_clear()
            .args([
                "local-text",
                "--state-dir",
                &state_dir,
                "sam",
                address,
                "hello",
            ])
            .output()
            .expect("launch durable local-text")
    };

    let observed = run("kim");
    assert!(observed.status.success(), "{observed:?}");
    assert_eq!(observed.stdout, b"observe\n");

    let addressed = run("aelia");
    assert!(addressed.status.success(), "{addressed:?}");
    assert_eq!(addressed.stdout, b"respond\nHello.\n");

    let status = std::process::Command::new(env!("CARGO_BIN_EXE_aelia"))
        .env_clear()
        .args(["status", &state_dir])
        .output()
        .expect("launch status")
        .stdout;
    let status: serde_json::Value = serde_json::from_slice(&status).unwrap();
    // tick(now) at epoch-ms may adopt a real decay on the first turn plus
    // one adoption per ingest, so assert advancement, not an exact count.
    let revision = status["canonical"]["state_revision"]
        .as_u64()
        .expect("status reports state_revision");
    assert!(
        revision >= 2,
        "both turns must adopt state through the controller: {status}"
    );
}

#[test]
fn binary_chat_runs_transient_lines_through_controller_until_exit() {
    use std::io::Write;
    let dir = support::private_temp();
    let state_dir = dir.path().join("state").to_string_lossy().into_owned();
    let _service = support::TestService::start(std::path::Path::new(&state_dir), None);

    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_aelia"))
        .env_clear()
        .args(["chat", &state_dir])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("launch chat");
    {
        let stdin = child.stdin.as_mut().unwrap();
        writeln!(stdin, "hello").unwrap();
        writeln!(stdin, "exit").unwrap();
    }
    let output = child.wait_with_output().expect("chat exits");
    assert!(output.status.success(), "{output:?}");
    assert_eq!(output.stdout, b"Hello.\n");
}

#[test]
fn binary_chat_reads_layered_entity_and_interests() {
    use std::io::Write;
    let dir = support::private_temp();
    let config = dir.path().join("fixture.toml");
    std::fs::write(
        &config,
        "[core]\nentity_id='custom-fixture'\n[cognition]\ninterests=['gardening']\n",
    )
    .unwrap();
    let service = support::TestService::start(&dir.path().join("state"), Some(&config));
    let mut child = service
        .command("chat")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    writeln!(stdin, "hello").unwrap();
    writeln!(stdin, "exit").unwrap();
    drop(stdin);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert_eq!(
        output.stderr,
        b"AELIA diagnostic: Reasoning is unavailable: no verified engine is active.\n"
    );
    assert_eq!(
        SqliteStore::inspect_existing(&dir.path().join("state"))
            .unwrap()
            .0,
        EntityId::new("custom-fixture")
    );
}
