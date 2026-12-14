mod support;

use aelia_domain::{
    AttemptResult, DeliveryId, EntityId, TaskCommand, TaskId, TaskOutcome, TaskState,
};
use aelia_infra::storage::SqliteStore;

#[test]
fn waiting_delivery_survives_restart_and_only_matching_ack_settles_it() {
    let dir = support::private_temp();
    let entity = EntityId::new("fixture");
    let task = {
        let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
        let TaskOutcome::Admitted(task) = store
            .task_command(TaskCommand::Admit {
                decision: "decision-a".into(),
                deadline: 100,
                now: 0,
            })
            .unwrap()
        else {
            panic!("expected task");
        };
        let TaskOutcome::Claimed(attempt) = store
            .task_command(TaskCommand::Claim { task, now: 1 })
            .unwrap()
        else {
            panic!("expected claim");
        };
        assert_eq!(
            store
                .task_command(TaskCommand::Complete {
                    attempt,
                    result: AttemptResult::WaitingDelivery(DeliveryId(5)),
                    now: 2
                })
                .unwrap(),
            TaskOutcome::Transition(TaskState::WaitingDelivery(DeliveryId(5)))
        );
        task
    };
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    store.task_command(TaskCommand::Recover { now: 5 }).unwrap();
    assert_eq!(
        store.task_state(task).unwrap(),
        Some(TaskState::WaitingDelivery(DeliveryId(5)))
    );
    assert!(
        store
            .task_command(TaskCommand::Acknowledge {
                task,
                delivery: DeliveryId(9),
                now: 5
            })
            .is_err()
    );
    assert_eq!(
        store
            .task_command(TaskCommand::Acknowledge {
                task,
                delivery: DeliveryId(5),
                now: 5
            })
            .unwrap(),
        TaskOutcome::Transition(TaskState::Succeeded)
    );
    assert!(
        store
            .task_command(TaskCommand::Claim { task, now: 6 })
            .is_err()
    );
    assert_eq!(store.head().unwrap().state_revision, 0);
    assert_eq!(store.head().unwrap().sequence, 4);
}

#[test]
fn expired_delivery_state_survives_restart_and_late_ack_only_reconciles() {
    let dir = support::private_temp();
    let entity = EntityId::new("fixture");
    let task = {
        let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
        let TaskOutcome::Admitted(task) = store
            .task_command(TaskCommand::Admit {
                decision: "late-receipt".into(),
                deadline: 5,
                now: 0,
            })
            .unwrap()
        else {
            panic!("admit");
        };
        let TaskOutcome::Claimed(attempt) = store
            .task_command(TaskCommand::Claim { task, now: 1 })
            .unwrap()
        else {
            panic!("claim");
        };
        store
            .task_command(TaskCommand::Complete {
                attempt,
                result: AttemptResult::WaitingDelivery(DeliveryId(8)),
                now: 2,
            })
            .unwrap();
        store.task_command(TaskCommand::Recover { now: 5 }).unwrap();
        task
    };
    let mut recovered = SqliteStore::open(dir.path(), &entity).unwrap();
    let expired = TaskState::ExpiredDelivery(DeliveryId(8));
    assert_eq!(recovered.task_state(task).unwrap(), Some(expired));
    let ack = TaskCommand::Acknowledge {
        task,
        delivery: DeliveryId(8),
        now: 6,
    };
    assert_eq!(
        recovered.task_command(ack.clone()).unwrap(),
        TaskOutcome::Transition(expired)
    );
    let sequence = recovered.head().unwrap().sequence;
    assert_eq!(
        recovered.task_command(ack).unwrap(),
        TaskOutcome::Transition(expired)
    );
    assert_eq!(recovered.head().unwrap().sequence, sequence);
}

#[test]
fn checkpoint_includes_committed_wal_and_waiting_task_without_dispatch() {
    let root = support::private_temp();
    let source = root.path().join("live");
    let backup = root.path().join("checkpoint");
    let entity = EntityId::new("fixture");
    let mut live = SqliteStore::open(&source, &entity).unwrap();
    let TaskOutcome::Admitted(task) = live
        .task_command(TaskCommand::Admit {
            decision: "capture".into(),
            deadline: 50,
            now: 0,
        })
        .unwrap()
    else {
        panic!("expected task");
    };
    let TaskOutcome::Claimed(attempt) = live
        .task_command(TaskCommand::Claim { task, now: 1 })
        .unwrap()
    else {
        panic!("expected attempt");
    };
    live.task_command(TaskCommand::Complete {
        attempt,
        result: AttemptResult::WaitingDelivery(DeliveryId(11)),
        now: 2,
    })
    .unwrap();
    let head = live.head().unwrap();
    live.backup_to_new_directory(&backup).unwrap();
    assert!(live.backup_to_new_directory(&backup).is_err());
    let mut restored = SqliteStore::open(&backup, &entity).unwrap();
    restored
        .task_command(TaskCommand::Recover { now: 10 })
        .unwrap();
    assert_eq!(restored.head().unwrap(), head);
    assert_eq!(
        restored.task_state(task).unwrap(),
        Some(TaskState::WaitingDelivery(DeliveryId(11)))
    );
}

#[test]
fn interrupted_attempt_fence_and_deadline_survive_restart() {
    let dir = support::private_temp();
    let entity = EntityId::new("fixture");
    let old = {
        let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
        store
            .task_command(TaskCommand::Admit {
                decision: "decision-b".into(),
                deadline: 10,
                now: 0,
            })
            .unwrap();
        let TaskOutcome::Claimed(attempt) = store
            .task_command(TaskCommand::Claim {
                task: TaskId(1),
                now: 1,
            })
            .unwrap()
        else {
            panic!("expected claim");
        };
        attempt
    };
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    store.task_command(TaskCommand::Recover { now: 5 }).unwrap();
    let TaskOutcome::Claimed(current) = store
        .task_command(TaskCommand::Claim {
            task: TaskId(1),
            now: 6,
        })
        .unwrap()
    else {
        panic!("expected claim");
    };
    assert!(current.fence > old.fence);
    assert!(
        store
            .task_command(TaskCommand::Complete {
                attempt: old,
                result: AttemptResult::LocalComplete,
                now: 7
            })
            .is_err()
    );
    store
        .task_command(TaskCommand::Recover { now: 10 })
        .unwrap();
    assert_eq!(
        store.task_state(TaskId(1)).unwrap(),
        Some(TaskState::Expired)
    );
    assert!(
        store
            .task_command(TaskCommand::Claim {
                task: TaskId(1),
                now: 11
            })
            .is_err()
    );
}
