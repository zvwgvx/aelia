mod support;

use aelia_core::executive::goals::{
    FollowUpCandidate, FollowUpPlan, FollowUpReview, GoalCommand, GoalError, GoalState,
};
use aelia_core::{
    cognition::CognitiveDynamics,
    executive::scheduler::CognitiveScheduler,
    state::kernel::{StateKernel, StateStore},
};
use aelia_domain::{
    Audience, CanonicalCommand, CognitionConfig, CommitError, DecisionOutcome, DecisionReason,
    EntityId, Interest, ParticipationDecision, SemanticTopic, TopicPriority,
};
use aelia_infra::storage::{GoalCommitError, ParticipationCommit, ParticipationError, SqliteStore};

#[test]
fn durable_goal_transition_is_revision_checked_and_journaled() {
    let dir = support::private_temp();
    let entity = EntityId::new("fixture");
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let goal = store
        .goal_command("read-test", 0, GoalCommand::Propose)
        .unwrap();
    assert_eq!(
        (goal.state, goal.revision, goal.sequence),
        (GoalState::Proposed, 1, 1)
    );
    assert_eq!(
        store.goal_command("read-test", 0, GoalCommand::Activate { admitted: true }),
        Err(GoalCommitError::RevisionConflict { actual: 1 })
    );
    drop(store);
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    assert_eq!(store.goal("read-test").unwrap(), Some(goal));
    let active = store
        .goal_command("read-test", 1, GoalCommand::Activate { admitted: true })
        .unwrap();
    assert_eq!((active.state, active.revision), (GoalState::Active, 2));
    assert_eq!(store.head().unwrap().sequence, 2);
}

#[test]
fn durable_goal_rejects_missing_evidence_without_advancing_sequence() {
    let dir = support::private_temp();
    let mut store = SqliteStore::open(dir.path(), &EntityId::new("fixture")).unwrap();
    store
        .goal_command("read-test", 0, GoalCommand::Propose)
        .unwrap();
    store
        .goal_command("read-test", 1, GoalCommand::Activate { admitted: true })
        .unwrap();
    assert_eq!(
        store.goal_command(
            "read-test",
            2,
            GoalCommand::Achieve {
                evidence: Some(100)
            }
        ),
        Err(GoalCommitError::Rule(GoalError::EvidenceRequired))
    );
    assert_eq!(store.head().unwrap().sequence, 2);
    let evidence = store
        .commit(&CanonicalCommand::SetState {
            key: "fixture-record".into(),
            expected_revision: 0,
            value: 7,
        })
        .unwrap()
        .sequence
        .unwrap();
    let goal = store
        .goal_command(
            "read-test",
            2,
            GoalCommand::Achieve {
                evidence: Some(evidence),
            },
        )
        .unwrap();
    assert_eq!(goal.state, GoalState::Achieved { evidence });
    assert_eq!(store.head().unwrap().state_revision, 1);
}

#[test]
fn follow_up_commit_fences_goal_and_scheduler_together_across_reopen() {
    let dir = support::private_temp();
    let entity = EntityId::new("fixture");
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let config = CognitionConfig {
        interests: vec![Interest::new("paper-folding", &[])],
        scheduler_cooldown_ms: 5,
        quota_window_ms: 30,
        intention_ttl_ms: 7,
        ..CognitionConfig::default()
    };
    let scheduler = CognitiveScheduler::new(config.clone());
    let commit = |store: &mut SqliteStore, now, source, plan: &FollowUpPlan| {
        let head = store.head().unwrap();
        let snapshot = store.state_snapshot().unwrap();
        let current = snapshot.state();
        let observation = if matches!(plan, FollowUpPlan::Form { .. }) {
            CognitiveDynamics::new(config.clone()).attend_to_topic(
                current,
                &SemanticTopic {
                    label: "paper-folding".into(),
                    priority: TopicPriority::Substantive,
                    addressed: true,
                },
                "report".into(),
                now,
            )
        } else {
            None
        };
        let proposal = scheduler
            .follow_up_proposal(current, observation.as_ref(), "report", now)
            .unwrap();
        let after = StateKernel::project(current, &proposal, now, &config).unwrap();
        let mut decision = ParticipationDecision::new(
            DecisionOutcome::Observe,
            DecisionReason::SemanticObservation,
            None,
            Audience::Group,
            false,
            None,
        );
        decision.decision_id = format!("decision:{}", head.sequence + 1);
        decision.context_ref = Some(format!(
            "cds-context:{}:{}",
            aelia_core::cognition::decision::FOLLOW_UP_POLICY_REVISION,
            decision.decision_id
        ));
        decision.state_revision = after.revision;
        decision.identity_revision = store.identity_revision().unwrap();
        store.commit_with_follow_up(
            ParticipationCommit {
                decision: &decision,
                proposal: Some(&proposal),
                snapshot: &snapshot,
                cognition: &config,
                now_ms: now,
                source_key: Some(source),
                message: None,
                policy_revision: None,
                closes_defer: None,
                reviewed_goal: None,
                task_deadline: None,
                task_budget: None,
                checkpoint: None,
            },
            Some(plan),
        )
    };
    let opening = commit(
        &mut store,
        1,
        "local:open",
        &FollowUpPlan::Form {
            topic: "paper-folding".into(),
            priority: 38,
        },
    )
    .unwrap();
    let id = format!("self-follow-up-{}", opening.sequence);
    let close = |revision, action| FollowUpPlan::Review {
        opening_sequence: opening.sequence,
        revision,
        action,
    };
    let before = store.head().unwrap();
    assert_eq!(
        commit(
            &mut store,
            6,
            "local:stale",
            &close(1, FollowUpReview::RecordResolution)
        ),
        Err(ParticipationError::Store(CommitError::RevisionConflict {
            actual: 2
        }))
    );
    assert_eq!(store.head().unwrap(), before);
    assert!(
        store
            .participation_for_source("local:stale")
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.goal_command(
            &id,
            2,
            GoalCommand::Achieve {
                evidence: Some(opening.sequence)
            }
        ),
        Err(GoalCommitError::Rule(GoalError::InvalidTransition))
    );
    let wait = close(2, FollowUpReview::Suspend);
    let suspended = commit(&mut store, 6, "local:wait", &wait).unwrap();
    let duplicate = commit(&mut store, 11, "local:wait", &wait).unwrap();
    assert!(duplicate.duplicate);
    assert_eq!(suspended.sequence, duplicate.sequence);
    let suspended = store.goal(&id).unwrap().unwrap();
    assert_eq!(
        (suspended.state, suspended.revision),
        (GoalState::Suspended, 3)
    );
    assert_eq!(store.next_goal_review(6).unwrap(), None);
    drop(store);
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    assert_eq!(store.goal(&id).unwrap(), Some(suspended));
    assert_eq!(
        store.follow_up_candidate(opening.sequence, 7).unwrap(),
        Some(FollowUpCandidate::Review {
            opening_sequence: opening.sequence,
            revision: 3,
            state: GoalState::Suspended
        })
    );
    assert!(
        store
            .follow_up_candidate(opening.sequence, 121)
            .unwrap()
            .is_none()
    );
    store.expire_goals(121).unwrap();
    assert_eq!(store.goal(&id).unwrap().unwrap().state, GoalState::Failed);
    assert_eq!(store.task_usage(false).unwrap().queued, 0);
}
