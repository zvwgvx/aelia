use aelia_infra::platform::queue::{AdmissionQueue, EnqueueError};

#[test]
fn bounded_queue_applies_backpressure_without_dropping_the_rejected_item() {
    let (sender, receiver) = AdmissionQueue::bounded(1).unwrap();
    sender.try_send(String::from("first")).unwrap();
    let rejected = sender.try_send(String::from("second")).unwrap_err();
    assert_eq!(rejected, EnqueueError::Full(String::from("second")));
    assert_eq!(receiver.try_recv().unwrap(), "first");
    sender.try_send(rejected.into_inner()).unwrap();
    assert_eq!(receiver.try_recv().unwrap(), "second");
}

#[test]
fn disconnected_receiver_returns_unsent_item() {
    let (sender, receiver) = AdmissionQueue::bounded(1).unwrap();
    drop(receiver);
    assert_eq!(sender.try_send(7), Err(EnqueueError::Disconnected(7)));
}

#[test]
fn zero_capacity_is_rejected() {
    assert!(AdmissionQueue::<()>::bounded(0).is_err());
}
