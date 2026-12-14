use aelia_core::delivery::{
    DeliveryError, DeliveryLedger, DeliveryState, Destination, Grant, GrantRef, ResponseSlot,
};
use aelia_domain::{AttemptRef, TaskId};

#[test]
fn revoke_before_claim_blocks_but_cannot_undo_a_claimed_presentation() {
    let mut ledger = DeliveryLedger::default();
    let attempt = attempt(1, 1);
    let destination = Destination::local("console-a");
    let grant = ledger
        .set_grant(Grant::new("text", destination.clone(), 100))
        .unwrap();
    let first = ledger
        .prepare(
            ResponseSlot::new(attempt.task_id, 0),
            attempt,
            destination.clone(),
            grant.clone(),
            40,
        )
        .unwrap();
    ledger.revoke(&grant).unwrap();
    assert_eq!(
        ledger.claim(first, attempt, &destination, 5),
        Err(DeliveryError::Denied)
    );
    let grant = ledger
        .set_grant(Grant::new("text", destination.clone(), 100))
        .unwrap();
    let second = ledger
        .prepare(
            ResponseSlot::new(attempt.task_id, 1),
            attempt,
            destination.clone(),
            grant.clone(),
            40,
        )
        .unwrap();
    let dispatch = ledger.claim(second, attempt, &destination, 6).unwrap();
    ledger.revoke(&grant).unwrap();
    ledger.acknowledge(dispatch, "local-receipt").unwrap();
    assert_eq!(ledger.state(second), Some(DeliveryState::Acknowledged));
}

#[test]
fn lost_ack_is_uncertain_and_does_not_authorize_resending() {
    let mut ledger = DeliveryLedger::default();
    let (attempt, destination, grant) = prepare(&mut ledger);
    let id = ledger
        .prepare(
            ResponseSlot::new(attempt.task_id, 0),
            attempt,
            destination.clone(),
            grant,
            20,
        )
        .unwrap();
    let claim = ledger.claim(id, attempt, &destination, 5).unwrap();
    ledger.mark_uncertain(claim).unwrap();
    assert_eq!(ledger.state(id), Some(DeliveryState::Uncertain));
    assert_eq!(
        ledger.claim(id, attempt, &destination, 6),
        Err(DeliveryError::NotPending)
    );
    ledger.acknowledge(claim, "local-receipt").unwrap();
    assert_eq!(ledger.state(id), Some(DeliveryState::Acknowledged));
}

#[test]
fn changed_audience_stale_attempt_and_plain_draft_do_not_authorize_delivery() {
    let mut ledger = DeliveryLedger::default();
    let (attempt, destination, grant) = prepare(&mut ledger);
    let slot = ResponseSlot::new(attempt.task_id, 0);
    let id = ledger
        .prepare(slot, attempt, destination.clone(), grant.clone(), 20)
        .unwrap();
    assert_eq!(
        ledger.prepare(slot, attempt, destination.clone(), grant, 20),
        Ok(id)
    );
    let stale = AttemptRef {
        fence: attempt.fence + 1,
        ..attempt
    };
    assert_eq!(
        ledger.claim(id, stale, &destination, 5),
        Err(DeliveryError::StaleAttempt)
    );
    assert_eq!(
        ledger.claim(id, attempt, &Destination::local("somewhere-else"), 5),
        Err(DeliveryError::Denied)
    );
    assert_eq!(ledger.state(id), Some(DeliveryState::Pending));
}

fn attempt(id: u64, fence: u64) -> AttemptRef {
    AttemptRef {
        task_id: TaskId(id),
        attempt_id: 1,
        fence,
    }
}

fn prepare(ledger: &mut DeliveryLedger) -> (AttemptRef, Destination, GrantRef) {
    let attempt = attempt(1, 1);
    let destination = Destination::local("console-a");
    let grant = ledger
        .set_grant(Grant::new("text", destination.clone(), 100))
        .unwrap();
    (attempt, destination, grant)
}
