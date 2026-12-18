use aelia_core::executive::scheduler::{Opportunity, Scheduler, Trigger};

#[test]
fn internal_trigger_chooses_bounded_local_work_without_a_user_message() {
    let mut scheduler = Scheduler::new(10, 2);
    let selected = scheduler
        .choose(Trigger::Timer, Opportunity::ReviewPendingGoals, 100)
        .unwrap();
    assert_eq!(selected.opportunity(), Opportunity::ReviewPendingGoals);
    assert!(
        scheduler
            .choose(Trigger::Timer, Opportunity::ReviewPendingGoals, 109)
            .is_none()
    );
    assert!(
        scheduler
            .choose(Trigger::Timer, Opportunity::ReviewPendingGoals, 110)
            .is_some()
    );
    assert!(
        scheduler
            .choose(Trigger::Timer, Opportunity::ReviewPendingGoals, 150)
            .is_none()
    );
}

#[test]
fn output_does_not_trigger_self_feedback_or_consume_a_budget_slot() {
    let mut scheduler = Scheduler::new(10, 1);
    assert!(
        scheduler
            .choose(Trigger::OwnOutput, Opportunity::ReviewPendingGoals, 100)
            .is_none()
    );
    assert!(
        scheduler
            .choose(Trigger::Timer, Opportunity::ReviewPendingGoals, 100)
            .is_some()
    );
}
