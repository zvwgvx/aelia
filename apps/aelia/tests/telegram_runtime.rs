use aelia_infra::platform::telegram::bot::polling::{
    PendingAction, PollCheckpoint, PollingState, ReplayEvidence,
};
use aelia_infra::platform::telegram::bot::runtime::{PollRuntime, RuntimeError};
use serde_json::json;

#[test]
fn fetched_batch_selects_only_the_pending_update() {
    use aelia_infra::platform::telegram::bot::runtime::PendingBatch;
    let updates = vec![json!({"update_id": 12}), json!({"update_id": 14})];
    let batch = PendingBatch::new(updates);
    assert_eq!(
        batch.get(PendingAction::Process(14)).unwrap()["update_id"],
        14
    );
    assert_eq!(
        batch.get(PendingAction::Reconcile(12)).unwrap()["update_id"],
        12
    );
    assert!(batch.get(PendingAction::Done).is_none());
    assert!(batch.get(PendingAction::Retry(99)).is_none());
}

#[test]
fn checkpoint_failure_halts_before_any_offset_can_be_reused() {
    let state = PollingState::restore(None, "bot", 100).unwrap();
    let mut runtime = PollRuntime::new(state);
    assert_eq!(runtime.begin_poll(100).unwrap(), None);
    assert_eq!(
        runtime
            .receive_batch(&[json!({"update_id": 12})], 100)
            .unwrap(),
        PendingAction::Reconcile(12)
    );
    assert_eq!(
        runtime.reconcile(12, ReplayEvidence::New).unwrap(),
        PendingAction::Process(12)
    );
    assert_eq!(
        runtime.complete_terminal(12, |_| Err(())).unwrap_err(),
        RuntimeError::CheckpointFailed
    );
    assert_eq!(runtime.begin_poll(101).unwrap_err(), RuntimeError::Halted);
}

#[test]
fn checkpoint_panic_halts_before_offset_can_be_reused() {
    let state = PollingState::restore(None, "bot", 100).unwrap();
    let mut runtime = PollRuntime::new(state);
    runtime.begin_poll(100).unwrap();
    runtime
        .receive_batch(&[json!({"update_id": 12})], 100)
        .unwrap();
    runtime.reconcile(12, ReplayEvidence::New).unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = runtime.complete_terminal(12, |_| panic!("storage panic"));
    }));
    assert!(result.is_err());
    assert_eq!(runtime.begin_poll(101).unwrap_err(), RuntimeError::Halted);
}

#[test]
fn already_terminal_replay_checkpoints_before_advancing() {
    let state = PollingState::restore(None, "bot", 100).unwrap();
    let mut runtime = PollRuntime::new(state);
    runtime.begin_poll(100).unwrap();
    runtime
        .receive_batch(&[json!({"update_id": 12})], 100)
        .unwrap();
    let mut saved = None;
    assert_eq!(
        runtime
            .reconcile_terminal(12, |checkpoint| {
                saved = checkpoint.next_offset;
                Ok(())
            })
            .unwrap(),
        PendingAction::Done
    );
    assert_eq!(saved, Some(13));
    assert_eq!(runtime.begin_poll(101).unwrap(), Some(13));
}

#[test]
fn failed_poll_can_be_cancelled_without_acknowledging() {
    let state = PollingState::restore(None, "bot", 100).unwrap();
    let mut runtime = PollRuntime::new(state);
    assert_eq!(runtime.begin_poll(100).unwrap(), None);
    runtime.cancel_poll().unwrap();
    assert_eq!(runtime.begin_poll(101).unwrap(), None);
}

#[test]
fn retryable_admission_never_acknowledges_the_pending_update() {
    let checkpoint = PollCheckpoint {
        account: "bot".into(),
        epoch: 1,
        next_offset: Some(12),
        last_observed_at: Some(100),
    };
    let mut runtime =
        PollRuntime::new(PollingState::restore(Some(checkpoint), "bot", 100).unwrap());
    assert_eq!(runtime.begin_poll(100).unwrap(), Some(12));
    assert_eq!(
        runtime
            .receive_batch(&[json!({"update_id": 12}), json!({"update_id": 13})], 100)
            .unwrap(),
        PendingAction::Process(12)
    );
    assert_eq!(
        runtime.complete_retryable(12).unwrap(),
        PendingAction::Retry(12)
    );
    runtime.retry_from_prefix().unwrap();
    assert_eq!(runtime.begin_poll(101).unwrap(), Some(12));
}

#[test]
fn committed_terminal_checkpoint_allows_next_offset() {
    let state = PollingState::restore(None, "bot", 100).unwrap();
    let mut runtime = PollRuntime::new(state);
    runtime.begin_poll(100).unwrap();
    runtime
        .receive_batch(&[json!({"update_id": 12})], 100)
        .unwrap();
    runtime.reconcile(12, ReplayEvidence::New).unwrap();
    let mut saved: Option<PollCheckpoint> = None;
    runtime
        .complete_terminal(12, |checkpoint| {
            saved = Some(checkpoint.clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(saved.unwrap().next_offset, Some(13));
    assert_eq!(runtime.begin_poll(101).unwrap(), Some(13));
}
