use aelia_core::tasks::{Executive, TransitionError};
use aelia_domain::{AttemptResult, DeliveryId, TaskState};

#[test]
fn duplicate_admission_has_one_running_owner_and_late_result_is_fenced() {
    let mut core = Executive::default();
    let task = core.admit("decision-a", 30, 0).unwrap();
    assert_eq!(core.admit("decision-a", 30, 1), Ok(task));
    let attempt = core.claim(task, 1).unwrap();
    assert_eq!(core.claim(task, 2), Err(TransitionError::NotQueued));
    core.cancel_task(task).unwrap();
    assert_eq!(
        core.complete(attempt, AttemptResult::LocalComplete, 3),
        Err(TransitionError::StaleAttempt)
    );
    assert_eq!(core.state(task), Some(TaskState::Cancelled));
}

#[test]
fn waiting_delivery_releases_slot_and_receipt_never_reopens_engine() {
    let mut core = Executive::default();
    let first = core.admit("decision-a", 30, 0).unwrap();
    let second = core.admit("decision-b", 30, 0).unwrap();
    let attempt = core.claim(first, 1).unwrap();
    assert_eq!(core.claim(second, 1), Err(TransitionError::ForegroundBusy));
    let delivery = DeliveryId(1);
    assert_eq!(
        core.complete(attempt, AttemptResult::WaitingDelivery(delivery), 2),
        Ok(TaskState::WaitingDelivery(delivery))
    );
    let second_attempt = core.claim(second, 2).unwrap();
    assert_eq!(
        core.acknowledge_delivery_at(first, DeliveryId(99), 2),
        Err(TransitionError::WrongDelivery)
    );
    assert_eq!(
        core.acknowledge_delivery_at(first, delivery, 2),
        Ok(TaskState::Succeeded)
    );
    assert_eq!(
        core.acknowledge_delivery_at(first, delivery, 2),
        Ok(TaskState::Succeeded)
    );
    assert_eq!(core.claim(first, 3), Err(TransitionError::NotQueued));
    assert_eq!(
        core.complete(second_attempt, AttemptResult::LocalComplete, 4),
        Ok(TaskState::Succeeded)
    );
}

#[test]
fn recovery_at_delivery_deadline_marks_uncertainty_and_late_receipt_does_not_revive() {
    let mut core = Executive::default();
    let task = core.admit("decision-a", 5, 0).unwrap();
    let attempt = core.claim(task, 1).unwrap();
    let delivery = DeliveryId(5);
    core.complete(attempt, AttemptResult::WaitingDelivery(delivery), 2)
        .unwrap();
    core.recover(5);
    assert_eq!(core.state(task), Some(TaskState::ExpiredDelivery(delivery)));
    assert_eq!(
        core.acknowledge_delivery_at(task, delivery, 6),
        Ok(TaskState::ExpiredDelivery(delivery))
    );
    assert_eq!(core.claim(task, 7), Err(TransitionError::NotQueued));
}

#[test]
fn recovering_interrupted_work_keeps_original_deadline_and_waiting_delivery() {
    let mut core = Executive::default();
    let delivery_task = core.admit("decision-a", 30, 0).unwrap();
    let attempt = core.claim(delivery_task, 1).unwrap();
    core.complete(attempt, AttemptResult::WaitingDelivery(DeliveryId(1)), 2)
        .unwrap();
    let interrupted = core.admit("decision-b", 5, 0).unwrap();
    let previous = core.claim(interrupted, 2).unwrap();
    core.recover(5);
    assert_eq!(core.state(interrupted), Some(TaskState::Expired));
    assert_eq!(
        core.complete(previous, AttemptResult::LocalComplete, 5),
        Err(TransitionError::StaleAttempt)
    );
    assert_eq!(
        core.state(delivery_task),
        Some(TaskState::WaitingDelivery(DeliveryId(1)))
    );
}
