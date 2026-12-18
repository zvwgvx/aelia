use aelia_infra::platform::telegram::{
    bot::polling::{
        Disposition, PendingAction, PollCheckpoint, PollError, PollingState, ReplayEvidence,
    },
    normalization::{
        Actor, ChatKind, MessageContent, MessageOperation, NormalizeError, Reply, normalize_update,
    },
};
use serde_json::json;

#[test]
fn private_message_preserves_account_source_actor_and_empty_text() {
    let update = json!({
        "update_id": 120,
        "message": {
            "message_id": 45,
            "date": 1700000000,
            "chat": {"id": 23, "type": "private", "first_name": "Ada"},
            "from": {"id": 23, "is_bot": false, "first_name": "Ada"},
            "text": ""
        }
    });
    let event = normalize_update("bot-a", &update).unwrap().unwrap();
    assert_eq!(event.account, "bot-a");
    assert_eq!(event.source_update_id, 120);
    assert_eq!(event.chat_id, 23);
    assert_eq!(event.chat_kind, ChatKind::Private);
    assert_eq!(event.topic_id, None);
    assert_eq!(event.message_id, 45);
    assert_eq!(event.operation, MessageOperation::Create);
    assert_eq!(
        event.actor,
        Some(Actor {
            user_id: Some(23),
            sender_chat_id: None
        })
    );
    assert_eq!(event.reply_to, None);
    assert_eq!(event.content, MessageContent::Present(String::new()));
    assert_eq!(event.occurred_at, Some(1700000000));
    assert_eq!(event.edited_at, None);
}

#[test]
fn group_topic_reply_preserves_both_sender_chat_and_user() {
    let update = json!({
        "update_id": 121,
        "message": {
            "message_id": 46,
            "date": 1700000001,
            "chat": {"id": -10045, "type": "supergroup", "title": "fixture"},
            "from": {"id": 72, "is_bot": false, "first_name": "anonymous"},
            "sender_chat": {"id": -10045, "type": "supergroup", "title": "fixture"},
            "message_thread_id": 77,
            "reply_to_message": {
                "message_id": 44,
                "date": 1700000000,
                "chat": {"id": -10045, "type": "supergroup", "title": "fixture"}
            },
            "text": "response"
        }
    });
    let event = normalize_update("bot-b", &update).unwrap().unwrap();
    assert_eq!(event.account, "bot-b");
    assert_eq!(event.chat_id, -10045);
    assert_eq!(event.chat_kind, ChatKind::Supergroup);
    assert_eq!(event.topic_id, Some(77));
    assert_eq!(event.reply_to, Some(Reply::InChat { message_id: 44 }));
    assert_eq!(
        event.actor,
        Some(Actor {
            user_id: Some(72),
            sender_chat_id: Some(-10045)
        })
    );
    assert_eq!(event.content, MessageContent::Present("response".into()));
    assert!(!format!("{event:?}").contains("response"));
}

#[test]
fn edit_has_its_own_update_id_and_keeps_original_message_id() {
    let update = json!({
        "update_id": 122,
        "edited_message": {
            "message_id": 45,
            "date": 1700000000,
            "edit_date": 1700000100,
            "chat": {"id": -15, "type": "group", "title": "fixture"},
            "from": {"id": 17, "is_bot": false, "first_name": "Lee"},
            "text": "changed"
        }
    });
    let event = normalize_update("bot-a", &update).unwrap().unwrap();
    assert_eq!(event.source_update_id, 122);
    assert_eq!(event.message_id, 45);
    assert_eq!(event.chat_id, -15);
    assert_eq!(event.chat_kind, ChatKind::Group);
    assert_eq!(event.operation, MessageOperation::Edit);
    assert_eq!(event.occurred_at, Some(1700000000));
    assert_eq!(event.edited_at, Some(1700000100));
}

#[test]
fn missing_actor_and_text_remain_unavailable() {
    let update = json!({
        "update_id": 123,
        "message": {
            "message_id": 47,
            "date": 1700000001,
            "chat": {"id": -15, "type": "group", "title": "fixture"},
            "photo": [{"file_id": "fixture", "file_unique_id": "fixture-unique", "width": 1, "height": 1}]
        }
    });
    let event = normalize_update("bot-a", &update).unwrap().unwrap();
    assert_eq!(event.actor, None);
    assert_eq!(event.content, MessageContent::Unavailable);
    assert!(!format!("{event:?}").contains("fixture-unique"));
}

#[test]
fn external_reply_does_not_invent_a_target_chat_or_message() {
    let update = json!({
        "update_id": 124,
        "message": {
            "message_id": 48,
            "date": 1700000001,
            "chat": {"id": 2, "type": "private", "first_name": "fixture"},
            "external_reply": {"origin": {"type": "hidden_user", "date": 1700000000, "sender_user_name": "fixture"}},
            "text": "reply"
        }
    });
    let event = normalize_update("bot-a", &update).unwrap().unwrap();
    assert_eq!(
        event.reply_to,
        Some(Reply::External {
            chat_id: None,
            message_id: None
        })
    );
}

const DAY: u64 = 24 * 60 * 60;

fn active_state() -> PollingState {
    PollingState::restore(
        Some(PollCheckpoint {
            account: "bot-a".into(),
            epoch: 3,
            next_offset: Some(10),
            last_observed_at: Some(100),
        }),
        "bot-a",
        100,
    )
    .unwrap()
}

#[test]
fn ordered_prefix_stops_at_retryable_failure_and_supports_retry() {
    let mut state = active_state();
    assert_eq!(state.begin_poll(101).unwrap(), Some(10));
    assert_eq!(
        state.receive_batch(&[10, 11, 12], 102).unwrap(),
        PendingAction::Process(10)
    );
    assert_eq!(
        state.complete(10, Disposition::Terminal).unwrap(),
        PendingAction::Process(11)
    );
    assert_eq!(state.next_offset(), Some(11));
    assert_eq!(
        state.complete(11, Disposition::Retryable).unwrap(),
        PendingAction::Retry(11)
    );
    assert_eq!(state.next_offset(), Some(11));
    assert_eq!(state.begin_poll(103), Err(PollError::PendingBatch));
    assert_eq!(
        state.complete(12, Disposition::Terminal),
        Err(PollError::OutOfOrderCompletion)
    );
    assert_eq!(
        state.complete(11, Disposition::Terminal).unwrap(),
        PendingAction::Process(12)
    );
    assert_eq!(state.next_offset(), Some(12));
    assert_eq!(
        state.complete(12, Disposition::Terminal).unwrap(),
        PendingAction::Done
    );
    assert_eq!(state.begin_poll(104).unwrap(), Some(13));
}

#[test]
fn noncontiguous_ids_advance_without_waiting_for_absent_updates() {
    let mut state = active_state();
    assert_eq!(state.begin_poll(101).unwrap(), Some(10));
    assert_eq!(
        state.receive_batch(&[10, 13, 19], 102).unwrap(),
        PendingAction::Process(10)
    );
    assert_eq!(
        state.complete(10, Disposition::Terminal).unwrap(),
        PendingAction::Process(13)
    );
    assert_eq!(state.next_offset(), Some(11));
    assert_eq!(
        state.complete(13, Disposition::Terminal).unwrap(),
        PendingAction::Process(19)
    );
    assert_eq!(state.next_offset(), Some(14));
    assert_eq!(
        state.complete(19, Disposition::Terminal).unwrap(),
        PendingAction::Done
    );
    assert_eq!(state.begin_poll(103).unwrap(), Some(20));
}

#[test]
fn rejects_disordered_duplicate_or_stale_responses_without_partial_acceptance() {
    let mut state = active_state();
    assert_eq!(state.begin_poll(101).unwrap(), Some(10));
    assert_eq!(
        state.receive_batch(&[10, 12, 11], 102),
        Err(PollError::NonMonotonic)
    );
    assert_eq!(
        state.receive_batch(&[10, 10], 102),
        Err(PollError::NonMonotonic)
    );
    assert_eq!(
        state.receive_batch(&[9, 10], 102),
        Err(PollError::UnexpectedOffset)
    );
    assert_eq!(state.next_offset(), Some(10));
    assert_eq!(
        state.receive_batch(&[10], 102).unwrap(),
        PendingAction::Process(10)
    );
}

#[test]
fn idle_boundary_omits_offset_then_checks_earliest_replay_before_new_epoch() {
    let mut state = active_state();
    assert_eq!(state.begin_poll(100 + 6 * DAY - 1).unwrap(), Some(10));
    assert_eq!(
        state.receive_batch(&[], 100 + 6 * DAY - 1).unwrap(),
        PendingAction::Done
    );
    assert_eq!(state.begin_poll(100 + 6 * DAY).unwrap(), None);
    assert_eq!(
        state.receive_batch(&[2, 4], 100 + 6 * DAY).unwrap(),
        PendingAction::Reconcile(2)
    );
    assert_eq!(
        state.complete(2, Disposition::Terminal),
        Err(PollError::ReplayUnresolved)
    );
    assert_eq!(
        state.reconcile(2, ReplayEvidence::Uncertain).unwrap(),
        PendingAction::Reconcile(2)
    );
    assert_eq!(state.next_offset(), None);
    assert_eq!(
        state.reconcile(2, ReplayEvidence::New).unwrap(),
        PendingAction::Process(2)
    );
    assert_eq!(
        state.complete(2, Disposition::Terminal).unwrap(),
        PendingAction::Done
    );
    assert_eq!(state.checkpoint().epoch, 4);
    assert_eq!(state.begin_poll(100 + 6 * DAY + 1).unwrap(), Some(3));
    assert_eq!(
        state.receive_batch(&[4], 100 + 6 * DAY + 1).unwrap(),
        PendingAction::Process(4)
    );
}

#[test]
fn unknown_or_uncertain_startup_omits_offset_and_duplicate_replay_can_finish() {
    let mut state = PollingState::restore(None, "bot-a", 100).unwrap();
    assert_eq!(state.begin_poll(100).unwrap(), None);
    assert_eq!(
        state.receive_batch(&[50, 52], 101).unwrap(),
        PendingAction::Reconcile(50)
    );
    assert_eq!(
        state
            .reconcile(50, ReplayEvidence::AlreadyTerminal)
            .unwrap(),
        PendingAction::Done
    );
    assert_eq!(state.begin_poll(102).unwrap(), Some(51));
    assert_eq!(
        state.receive_batch(&[52], 102).unwrap(),
        PendingAction::Process(52)
    );

    let mut uncertain = PollingState::restore(
        Some(PollCheckpoint {
            account: "bot-a".into(),
            epoch: 8,
            next_offset: Some(90),
            last_observed_at: None,
        }),
        "bot-a",
        100,
    )
    .unwrap();
    assert_eq!(uncertain.begin_poll(100).unwrap(), None);
}

#[test]
fn failed_batch_can_be_repolled_without_confirming_failed_successors() {
    let mut state = active_state();
    assert_eq!(state.begin_poll(101).unwrap(), Some(10));
    assert_eq!(state.begin_poll(101), Err(PollError::PollInFlight));
    assert_eq!(
        state.receive_batch(&[10, 11, 12], 102).unwrap(),
        PendingAction::Process(10)
    );
    assert_eq!(
        state.complete(10, Disposition::Terminal).unwrap(),
        PendingAction::Process(11)
    );
    assert_eq!(
        state.complete(11, Disposition::Retryable).unwrap(),
        PendingAction::Retry(11)
    );
    state.retry_from_prefix().unwrap();
    assert_eq!(state.begin_poll(103).unwrap(), Some(11));
    assert_eq!(
        state.receive_batch(&[11, 12], 104).unwrap(),
        PendingAction::Process(11)
    );
}

#[test]
fn empty_reset_polls_keep_offset_omitted_and_clock_reversal_resets_it() {
    let mut state = active_state();
    assert_eq!(state.begin_poll(100 + 6 * DAY).unwrap(), None);
    assert_eq!(
        state.receive_batch(&[], 100 + 6 * DAY).unwrap(),
        PendingAction::Done
    );
    assert_eq!(state.begin_poll(100 + 6 * DAY + 1).unwrap(), None);
    state.cancel_poll().unwrap();
    assert_eq!(state.begin_poll(100 + 6 * DAY + 2).unwrap(), None);

    let mut state = active_state();
    assert_eq!(state.begin_poll(101).unwrap(), Some(10));
    assert_eq!(
        state.receive_batch(&[], 100),
        Err(PollError::ClockMovedBackwards)
    );
    assert_eq!(state.begin_poll(102).unwrap(), None);
}

#[test]
fn future_clock_on_restart_stays_omitted_until_fresh_epoch_is_committed() {
    let mut state = PollingState::restore(
        Some(PollCheckpoint {
            account: "bot-a".into(),
            epoch: 2,
            next_offset: Some(90),
            last_observed_at: Some(200),
        }),
        "bot-a",
        100,
    )
    .unwrap();
    assert_eq!(state.checkpoint().next_offset, None);
    assert_eq!(state.begin_poll(100).unwrap(), None);
    assert_eq!(
        state.receive_batch(&[1], 101).unwrap(),
        PendingAction::Reconcile(1)
    );
    assert_eq!(
        state.complete(1, Disposition::Terminal),
        Err(PollError::ReplayUnresolved)
    );
    assert_eq!(
        state.reconcile(1, ReplayEvidence::New).unwrap(),
        PendingAction::Process(1)
    );
    assert_eq!(
        state.complete(1, Disposition::Retryable).unwrap(),
        PendingAction::Retry(1)
    );
    state.retry_from_prefix().unwrap();
    assert_eq!(state.begin_poll(102).unwrap(), None);
}

#[test]
fn response_after_idle_threshold_is_not_acknowledged_with_stale_offset() {
    let mut state = active_state();
    assert_eq!(state.begin_poll(100 + 6 * DAY - 10).unwrap(), Some(10));
    assert_eq!(
        state.receive_batch(&[10], 100 + 6 * DAY + 1),
        Err(PollError::EpochBoundaryCrossed)
    );
    assert_eq!(state.begin_poll(100 + 6 * DAY + 2).unwrap(), None);
    assert_eq!(
        state.receive_batch(&[2, 4], 100 + 6 * DAY + 3).unwrap(),
        PendingAction::Reconcile(2)
    );
}

#[test]
fn invalid_clock_checkpoints_overflow_and_unknown_polls_fail_closed() {
    assert_eq!(
        PollingState::restore(
            Some(PollCheckpoint {
                account: "other-bot".into(),
                epoch: 0,
                next_offset: Some(10),
                last_observed_at: Some(10),
            }),
            "bot-a",
            10
        )
        .unwrap_err(),
        PollError::InvalidCheckpoint
    );
    let mut state = active_state();
    assert_eq!(
        state.receive_batch(&[10], 100),
        Err(PollError::NoPollInFlight)
    );
    assert_eq!(state.begin_poll(99).unwrap(), None);
    assert_eq!(
        state.receive_batch(&[i64::MAX], 100),
        Err(PollError::InvalidUpdateId)
    );
    assert_eq!(
        state.receive_batch(&[1], 100).unwrap(),
        PendingAction::Reconcile(1)
    );
    assert_eq!(state.begin_poll(101), Err(PollError::PendingBatch));
}

#[test]
fn inconsistent_reply_and_sender_never_fabricate_authorization_scope() {
    let mismatched = json!({
        "update_id": 201,
        "message": {
            "message_id": 1,
            "date": 1700000000,
            "chat": {"id": -100, "type": "supergroup", "title": "group"},
            "reply_to_message": {
                "message_id": 2,
                "date": 1700000000,
                "chat": {"id": -101, "type": "supergroup", "title": "other"}
            },
            "text": "fixture"
        }
    });
    assert_eq!(
        normalize_update("bot-a", &mismatched),
        Err(NormalizeError::InvalidMessage)
    );
    let bad_sender = json!({
        "update_id": 202,
        "message": {
            "message_id": 1,
            "date": 1700000000,
            "chat": {"id": 100, "type": "private", "first_name": "fixture"},
            "from": {"id": -200, "is_bot": false, "first_name": "fixture"},
            "text": "fixture"
        }
    });
    assert_eq!(
        normalize_update("bot-a", &bad_sender),
        Err(NormalizeError::InvalidMessage)
    );
}

#[test]
fn unsupported_update_is_separate_from_malformed_message() {
    assert_eq!(
        normalize_update(
            "bot-a",
            &json!({"update_id": 125, "callback_query": {"id": "fixture"}})
        ),
        Ok(None)
    );
    let malformed = json!({"update_id": 126, "message": {"message_id": 1, "chat": {"id": -1, "type": "unknown"}}});
    assert_eq!(
        normalize_update("bot-a", &malformed),
        Err(NormalizeError::InvalidChat)
    );
    let ambiguous = json!({"update_id": 127, "message": {}, "edited_message": {}});
    assert_eq!(
        normalize_update("bot-a", &ambiguous),
        Err(NormalizeError::AmbiguousMessage)
    );
    assert_eq!(
        normalize_update("", &json!({"update_id": 128})),
        Err(NormalizeError::InvalidAccount)
    );
}
