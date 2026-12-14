mod support;

use aelia::runtime::{Engine, EngineRequest, LocalTextInput, Runtime};
use aelia_domain::{DecisionOutcome, EntityId, TaskState};
use aelia_infra::storage::SqliteStore;

#[test]
fn durable_local_attempt_is_finished_before_reply_and_not_repeated_after_restart() {
    let temp = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut runtime = Runtime::new(entity.clone(), ReplyEngine);
    let input = LocalTextInput::group("eva", Some("aelia"), "A synthetic request");
    let first = {
        let mut store = SqliteStore::open(temp.path(), &entity).unwrap();
        let first = runtime
            .handle_durable_text(&mut store, "fixture-request", input.clone(), 1, 20)
            .unwrap();
        assert_eq!(first.local_output.as_deref(), Some("fixture reply"));
        assert_eq!(
            store.task_state(first.task_id.unwrap()).unwrap(),
            Some(TaskState::Succeeded)
        );
        first
    };
    let mut store = SqliteStore::open(temp.path(), &entity).unwrap();
    let mut runtime = Runtime::new(entity, NoCallEngine);
    let second = runtime
        .handle_durable_text(&mut store, "fixture-request", input, 2, 20)
        .unwrap();
    assert_eq!(second.task_id, first.task_id);
    assert!(second.local_output.is_none());
    assert!(second.engine_error.is_none());
}

#[test]
fn durable_observation_has_no_attempt_or_content_event() {
    let temp = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut runtime = Runtime::new(entity.clone(), NoCallEngine);
    let mut store = SqliteStore::open(temp.path(), &entity).unwrap();
    let observation = runtime
        .handle_durable_text(
            &mut store,
            "fixture-heard",
            LocalTextInput::group("eva", Some("someone-else"), "private transient text"),
            1,
            20,
        )
        .unwrap();
    assert_eq!(observation.decision.outcome, DecisionOutcome::Observe);
    assert!(observation.task_id.is_none());
    assert_eq!(store.head().unwrap().sequence, 0);
}

#[test]
fn queued_retry_runs_after_foreground_is_released_and_deadline_mismatch_conflicts() {
    use aelia_domain::{AttemptResult, TaskCommand, TaskOutcome};
    let temp = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(temp.path(), &entity).unwrap();
    let TaskOutcome::Admitted(first) = store
        .task_command(TaskCommand::Admit {
            decision: "other".into(),
            deadline: 100,
            now: 0,
        })
        .unwrap()
    else {
        panic!("admit");
    };
    let TaskOutcome::Claimed(attempt) = store
        .task_command(TaskCommand::Claim {
            task: first,
            now: 1,
        })
        .unwrap()
    else {
        panic!("claim");
    };
    let input = LocalTextInput::group("eva", Some("aelia"), "Synthetic reasoning");
    let mut runtime = Runtime::new(entity, ReplyEngine);
    assert!(
        runtime
            .handle_durable_text(&mut store, "queued", input.clone(), 2, 20)
            .is_err()
    );
    store
        .task_command(TaskCommand::Complete {
            attempt,
            result: AttemptResult::LocalComplete,
            now: 3,
        })
        .unwrap();
    assert!(
        runtime
            .handle_durable_text(&mut store, "queued", input.clone(), 4, 21)
            .is_err()
    );
    let turn = runtime
        .handle_durable_text(&mut store, "queued", input, 4, 20)
        .unwrap();
    assert_eq!(turn.local_output.as_deref(), Some("fixture reply"));
}

#[test]
fn elapsed_engine_deadline_never_releases_a_local_draft() {
    let temp = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(temp.path(), &entity).unwrap();
    let mut runtime = Runtime::new(entity, ReplyEngine);
    let input = LocalTextInput::group("eva", Some("aelia"), "Synthetic reasoning");
    let clock = {
        let mut times = [1, 5].into_iter();
        move || times.next().unwrap()
    };
    assert!(
        runtime
            .handle_durable_text_with_clock(&mut store, "late", input, 5, clock)
            .is_err()
    );
    let task = store.task_for_decision("late").unwrap().unwrap();
    assert_eq!(store.task_state(task).unwrap(), Some(TaskState::Expired));
}

struct ReplyEngine;
impl Engine for ReplyEngine {
    fn execute(&mut self, _request: EngineRequest) -> Result<Option<String>, String> {
        Ok(Some("fixture reply".into()))
    }
}
struct NoCallEngine;
impl Engine for NoCallEngine {
    fn execute(&mut self, _request: EngineRequest) -> Result<Option<String>, String> {
        panic!("engine must not run")
    }
}
