mod support;

#[path = "support/engine.rs"]
mod engine;
use aelia::runtime::controller::{Controller, ControllerConfig, ControllerError, LocalTurnStatus};
use aelia_core::tasks::TransitionError;
use aelia_domain::{
    DecisionOutcome, EnginePort, EngineRequest, EngineResult, EntityId, ProviderError, TaskState,
};
use aelia_infra::storage::SqliteStore;

fn controller<E: EnginePort>(store: SqliteStore, engine: E) -> Controller<E> {
    Controller::boot(
        ControllerConfig::new(EntityId::new("aelia"), 1_000),
        store,
        engine,
    )
    .unwrap()
}

#[test]
fn durable_local_attempt_is_finished_before_reply_and_not_repeated_after_restart() {
    let temp = support::private_temp();
    let entity = EntityId::new("aelia");
    let first = {
        let mut controller = controller(
            SqliteStore::open(temp.path(), &entity).unwrap(),
            reply_engine(),
        );
        let first = controller
            .ingest_local_text(
                Some("eva"),
                Some("aelia"),
                "A synthetic request",
                "fixture-request",
                Some(20),
                || 1,
            )
            .unwrap();
        assert_eq!(first.local_output.as_deref(), Some("fixture reply"));
        assert_eq!(first.status, LocalTurnStatus::EngineReply);
        assert_eq!(first.engine_attempt.unwrap().usage_tokens, None);
        assert!(first.engine_attempt.unwrap().call_latency_us.is_some());
        assert_eq!(
            controller
                .store()
                .task_state(first.task_id.unwrap())
                .unwrap(),
            Some(TaskState::Succeeded)
        );
        first
    };
    let mut controller = controller(
        SqliteStore::open(temp.path(), &entity).unwrap(),
        no_call_engine(),
    );
    let before = controller.store().head().unwrap();
    let second = controller
        .ingest_local_text(
            Some("eva"),
            Some("aelia"),
            "A synthetic request",
            "fixture-request",
            Some(20),
            || 2,
        )
        .unwrap();
    assert_eq!(second.task_id, first.task_id);
    assert_eq!(second.decision, first.decision);
    assert_eq!(second.sequence, first.sequence);
    assert_eq!(controller.store().head().unwrap(), before);
    assert!(second.local_output.is_none());
    assert!(second.engine_error.is_none());
    assert_eq!(second.status, LocalTurnStatus::Duplicate);
    assert!(second.engine_attempt.is_none());
    let task = controller
        .store()
        .task(second.task_id.unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(
        controller
            .store()
            .engine_usage(aelia_domain::AttemptRef {
                task_id: task.id,
                attempt_id: task.attempt,
                fence: task.fence
            })
            .unwrap(),
        Some(None)
    );
    let usage = controller.store().engine_usage_metrics().unwrap();
    assert_eq!(
        (
            usage.engine_attempts,
            usage.unknown_usage_attempts,
            usage.known_tokens
        ),
        (1, 1, 0)
    );
}

#[test]
fn admitted_generation_uses_only_the_current_canonical_persona_after_restart() {
    use aelia_domain::{CanonicalCommand, PersonaField, PersonaRevisionProposal};

    let temp = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(temp.path(), &entity).unwrap();
    let evidence = store
        .commit(&CanonicalCommand::SetState {
            key: "reviewed-persona".into(),
            expected_revision: 0,
            value: 1,
        })
        .unwrap()
        .sequence;
    for (version, field, value) in [
        (1, PersonaField::ReplyStyle, "brief"),
        (2, PersonaField::QuietPreference, "quiet"),
        (3, PersonaField::FocusInterest, "ceramic shades"),
    ] {
        store
            .review_persona_field(
                PersonaRevisionProposal {
                    base_revision: version,
                    field,
                    value: value.into(),
                    evidence,
                },
                1,
            )
            .unwrap();
    }
    let engine = engine::Fixture(|request: &EngineRequest| {
        let system = request.system_prompt.as_deref().unwrap();
        assert_eq!(request.identity_revision, 4);
        assert_eq!(system.matches("Default reply style:").count(), 1);
        assert!(system.contains("Default reply style: concise"));
        assert!(system.contains("Declared entity interest (context only): \"ceramic shades\""));
        assert!(!system.contains("quiet_preference") && !system.contains("claimed preference"));
        assert!(request.prompt.contains("claimed preference"));
        Ok(engine::complete(request, "fixture reply"))
    });
    let outcome = controller(store, engine)
        .ingest_text(
            "fixture-speaker",
            Some("aelia"),
            "My claimed preference is unrelated.",
            10,
            "persona-before-restart",
        )
        .unwrap();
    assert_eq!(outcome.status, LocalTurnStatus::EngineReply);
    assert_eq!(outcome.decision.identity_revision, 4);

    let mut store = SqliteStore::open(temp.path(), &entity).unwrap();
    assert_eq!(
        store.rollback_persona_field(PersonaField::ReplyStyle, 4, 1, 11),
        Ok(5)
    );
    drop(store);
    let engine = engine::Fixture(|request: &EngineRequest| {
        let system = request.system_prompt.as_deref().unwrap();
        assert_eq!(request.identity_revision, 5);
        assert!(!system.contains("Default reply style:") && !system.contains("quiet_preference"));
        assert!(system.contains("ceramic shades"));
        Ok(engine::complete(request, "fixture reply"))
    });
    let outcome = controller(SqliteStore::open(temp.path(), &entity).unwrap(), engine)
        .ingest_text(
            "fixture-speaker",
            Some("aelia"),
            "A different request.",
            12,
            "persona-after-restart",
        )
        .unwrap();
    assert_eq!(outcome.status, LocalTurnStatus::EngineReply);
    assert_eq!(outcome.decision.identity_revision, 5);
}

#[test]
fn chat_working_context_is_attributed_scoped_and_not_recovered_from_disk() {
    use aelia::{runtime::controller::LocalSubmission, runtime::perception::PerceptionGateway};
    use std::{
        sync::mpsc,
        time::{Duration, Instant},
    };

    let temp = support::private_temp();
    let entity = EntityId::new("aelia");
    let (seen, requests) = mpsc::channel();
    let engine = engine::Fixture(move |request: &EngineRequest| {
        seen.send((
            request.system_prompt.clone().unwrap(),
            request.prompt.clone(),
        ))
        .unwrap();
        Ok(engine::complete(request, "fixture reply"))
    });
    let (control, runner) = PerceptionGateway::new(controller(
        SqliteStore::open(temp.path(), &entity).unwrap(),
        engine,
    ))
    .start(|| 1, |_, _| {})
    .unwrap();
    let submit = |id, speaker: &str, addressed: &str, text: &str| {
        control
            .submit_chat(
                id,
                LocalSubmission {
                    speaker: speaker.into(),
                    addressed: Some(addressed.into()),
                    text: text.into(),
                    request_id: format!("working:{id}:{speaker}"),
                },
            )
            .unwrap()
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap()
    };
    let observed = submit(1, "imani", "liam", "quartz-in-bin-WH74");
    assert_eq!(observed.decision.outcome, DecisionOutcome::Observe);
    assert!(observed.local_output.is_none());
    assert!(requests.try_recv().is_err());
    let unknown = submit(2, "liam", "aelia", "synthetic request: what was reported?");
    let (_, prompt) = requests.try_recv().unwrap();
    assert!(!prompt.contains("WH74"));
    let reply = submit(1, "nadi", "aelia", "synthetic request: what was reported?");
    assert_eq!(reply.decision.recipient.as_ref().unwrap().as_str(), "nadi");
    let (system, prompt) = requests.try_recv().unwrap();
    assert!(!system.contains("WH74"));
    assert!(prompt.contains("speaker=\"imani\", addressed=\"liam\""));
    assert!(prompt.contains("quartz-in-bin-WH74"));
    let _ = submit(
        1,
        "nadi",
        "liam",
        "duplicate must not replace the canonical observation",
    );
    assert!(requests.try_recv().is_err());
    submit(
        1,
        "liam",
        "aelia",
        "synthetic request: what was the last reply?",
    );
    let (_, prompt) = requests.try_recv().unwrap();
    assert!(prompt.contains("speaker=\"aelia\", addressed=\"nadi\""));
    assert!(prompt.contains("fixture reply"));
    assert!(!prompt.contains("duplicate must not replace"));
    control
        .drain(Instant::now() + Duration::from_millis(500))
        .unwrap();
    assert!(!runner.join().unwrap().engine_inflight);

    let store = SqliteStore::open(temp.path(), &entity).unwrap();
    for sequence in [observed.sequence, unknown.sequence, reply.sequence] {
        assert_eq!(store.read_retained(sequence).unwrap(), None);
    }
    let engine = engine::Fixture(|request: &EngineRequest| {
        assert!(!request.prompt.contains("WH74") && !request.prompt.contains("fixture reply"));
        Ok(engine::complete(request, "new session"))
    });
    let (control, runner) = PerceptionGateway::new(controller(store, engine))
        .start(|| 2, |_, _| {})
        .unwrap();
    let reply = control
        .submit_chat(
            1,
            LocalSubmission {
                speaker: "imani".into(),
                addressed: Some("aelia".into()),
                text: "synthetic request: what was reported?".into(),
                request_id: "working-after-restart".into(),
            },
        )
        .unwrap()
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap();
    assert_eq!(reply.local_output.as_deref(), Some("new session"));
    control
        .drain(Instant::now() + Duration::from_millis(500))
        .unwrap();
    assert!(!runner.join().unwrap().engine_inflight);
}

#[test]
fn reasoning_history_respects_named_group_and_direct_peer_within_one_terminal() {
    use aelia::runtime::{
        cognition::decision::{LocalAudience, LocalTopology},
        controller::LocalSubmission,
        perception::PerceptionGateway,
    };
    use std::{
        io::Write,
        sync::mpsc,
        time::{Duration, Instant},
    };

    let entity = EntityId::new("aelia");
    let (seen, prompts) = mpsc::channel();
    let engine = engine::Fixture(move |request: &EngineRequest| {
        seen.send(request.prompt.clone()).unwrap();
        Ok(engine::complete(request, "scope-test reply"))
    });
    let dir = support::private_temp();
    let (control, runner) = PerceptionGateway::new(controller(
        SqliteStore::open(dir.path(), &entity).unwrap(),
        engine,
    ))
    .start(|| 1, |_, _| {})
    .unwrap();
    let wait = Duration::from_secs(2);
    let session = control
        .attach_terminal()
        .unwrap()
        .recv_timeout(wait)
        .unwrap()
        .unwrap();
    let submit = |line,
                  (speaker, addressed): (&str, &str),
                  (audience, conversation, reply_to): (_, Option<&str>, _),
                  text: &str| {
        control
            .submit_nonconfidential_turn(
                session.terminal,
                LocalSubmission {
                    speaker: speaker.into(),
                    addressed: Some(addressed.into()),
                    text: text.into(),
                    request_id: format!("audience:{line}"),
                },
                LocalTopology {
                    conversation: conversation.map(str::to_owned),
                    audience,
                    reply_to,
                },
                Some(line),
            )
            .unwrap()
            .recv_timeout(wait)
            .unwrap()
    };
    let acknowledge = |outcome: aelia::runtime::controller::IngestOutcome| {
        let claim = control
            .claim_presentation(
                outcome.presentation.unwrap().delivery_id,
                session.terminal,
                outcome.local_output.unwrap(),
            )
            .unwrap()
            .recv_timeout(wait)
            .unwrap()
            .unwrap();
        let (written, receipt) = claim.render(&mut Vec::new(), |out, text| writeln!(out, "{text}"));
        written.unwrap();
        assert!(
            control
                .record_presentation(receipt, Some(session.terminal.0))
                .unwrap()
                .recv_timeout(wait)
                .unwrap()
                .unwrap()
                .is_some()
        );
    };
    use aelia_domain::{ActorId, Audience, CanonicalCommand, CommitError, ConversationScope};
    let group_a = (LocalAudience::Group, Some("garden-a"), None);
    let group_b = (LocalAudience::Group, Some("garden-b"), None);
    let dyad = (LocalAudience::Direct, Some("same-label"), None);
    let observed = submit(1, ("fern", "moss"), group_a, "synthetic group marker GR-70").unwrap();
    assert_eq!(observed.decision.outcome, DecisionOutcome::Observe);
    let other = submit(
        2,
        ("clover", "reed"),
        group_b,
        "different group marker GR-72",
    )
    .unwrap();
    assert_eq!(other.decision.outcome, DecisionOutcome::Observe);
    let duplicate = submit(1, ("fern", "moss"), group_a, "synthetic group marker GR-70").unwrap();
    assert_eq!(duplicate.status, LocalTurnStatus::Duplicate);
    assert_eq!(duplicate.sequence, observed.sequence);
    assert!(matches!(
        submit(1, ("fern", "moss"), group_b, "scope collision"),
        Err(ControllerError::Task(TransitionError::Conflict))
    ));
    assert!(matches!(
        submit(
            3,
            ("clover", "aelia"),
            (group_b.0, group_b.1, Some(1)),
            "Foreign reply"
        ),
        Err(ControllerError::InvalidInput)
    ));
    let first_direct =
        submit(4, ("fern", "aelia"), dyad, "synthetic private marker DR-71").unwrap();
    let first_task = first_direct.task_id.unwrap();
    let first_delivery = first_direct.presentation.as_ref().unwrap().delivery_id;
    acknowledge(first_direct);
    let direct = prompts.recv_timeout(wait).unwrap();
    assert!(!direct.contains("GR-70") && !direct.contains("GR-72"));
    let peer = submit(5, ("reed", "aelia"), dyad, "Question from a different peer").unwrap();
    let peer_prompt = prompts.recv_timeout(wait).unwrap();
    assert!(!peer_prompt.contains("DR-71") && !peer_prompt.contains("scope-test reply"));
    acknowledge(peer);
    let followup = submit(
        6,
        ("fern", "aelia"),
        (dyad.0, dyad.1, Some(4)),
        "Follow-up from the same peer",
    )
    .unwrap();
    let followup_prompt = prompts.recv_timeout(wait).unwrap();
    assert!(followup_prompt.contains("DR-71") && followup_prompt.contains("scope-test reply"));
    assert!(!followup_prompt.contains("GR-70") && !followup_prompt.contains("different peer"));
    acknowledge(followup);
    let group = submit(
        7,
        ("moss", "aelia"),
        (group_a.0, group_a.1, Some(1)),
        "Group follow-up question",
    )
    .unwrap();
    assert_eq!(group.decision.audience, Audience::Group);
    assert_eq!(group.decision.recipient, Some(ActorId::new("moss")));
    let group_prompt = prompts.recv_timeout(wait).unwrap();
    assert!(group_prompt.contains("GR-70"));
    assert!(
        !group_prompt.contains("DR-71")
            && !group_prompt.contains("GR-72")
            && !group_prompt.contains("scope-test reply")
    );
    acknowledge(group);
    let unknown = submit(
        8,
        ("fern", "aelia"),
        (LocalAudience::Unknown, None, None),
        "Question with unknown audience",
    );
    let unknown_prompt = prompts.recv_timeout(wait).unwrap();
    assert!(
        !unknown_prompt.contains("GR-70")
            && !unknown_prompt.contains("DR-71")
            && !unknown_prompt.contains("scope-test reply")
    );
    assert!(matches!(unknown, Err(ControllerError::InvalidInput)));
    control.drain(Instant::now() + wait).unwrap();
    assert!(!runner.join().unwrap().engine_inflight);

    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let fern = ActorId::new("fern");
    let reed = ActorId::new("reed");
    let group = ConversationScope::local_chat("garden-a", &Audience::Group).unwrap();
    let other_group = ConversationScope::local_chat("garden-b", &Audience::Group).unwrap();
    let direct =
        ConversationScope::local_chat("same-label", &Audience::Participant(fern.clone())).unwrap();
    assert_eq!(
        store.social_interactions(&group, &fern, None, 10).unwrap()[0].event_sequence,
        observed.sequence
    );
    assert_eq!(
        store
            .social_interactions(&group, &fern, None, 10)
            .unwrap()
            .len(),
        1
    );
    assert!(
        store
            .social_interactions(&other_group, &fern, None, 10)
            .unwrap()
            .is_empty()
    );
    assert!(
        store
            .social_interactions(&direct, &reed, None, 10)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store
            .scoped_relationship(&direct, &fern, 1)
            .unwrap()
            .unwrap()
            .observed_interactions,
        2
    );
    assert_eq!(
        store
            .task(first_task)
            .unwrap()
            .unwrap()
            .context
            .unwrap()
            .scope,
        Some(direct.clone())
    );
    let raw = rusqlite::Connection::open_with_flags(
        dir.path().join("canonical.sqlite3"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let scoped_receipt: (String, String, String) = raw
        .query_row(
            "SELECT e.visibility,e.conversation_id,e.conversation_thread FROM events e
         JOIN local_presentations p ON p.receipt_sequence=e.sequence WHERE p.delivery_id=?1",
            [i64::try_from(first_delivery.0).unwrap()],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        scoped_receipt,
        ("private".into(), "same-label".into(), "fern".into())
    );
    let head = store.head().unwrap();
    assert!(matches!(
        store.commit(&CanonicalCommand::RetainLocalPresentation {
            key: "no-scope-promotion".into(),
            delivery: first_delivery,
            rendered_text: "scope-test reply".into(),
            purpose: "synthetic test".into(),
        }),
        Err(CommitError::InvalidInput)
    ));
    assert_eq!(store.head().unwrap(), head);
    let direct_binding = aelia_domain::MemoryBinding {
        bank: "fern-bank".into(),
        conversation: Some(direct.clone()),
        revision: 1,
    };
    let group_binding = aelia_domain::MemoryBinding {
        bank: "garden-bank".into(),
        conversation: Some(group.clone()),
        revision: 1,
    };
    store.bind_memory(&direct_binding).unwrap();
    store.bind_memory(&group_binding).unwrap();
    let retain = |binding: aelia_domain::MemoryBinding, text: &str| {
        CanonicalCommand::RetainScopedPresentation {
            key: "scoped-receipt".into(),
            binding,
            delivery: first_delivery,
            rendered_text: text.into(),
            purpose: "synthetic test".into(),
        }
    };
    for command in [
        retain(group_binding, "scope-test reply"),
        retain(direct_binding.clone(), "altered"),
    ] {
        assert_eq!(store.commit(&command), Err(CommitError::InvalidInput));
        assert_eq!(store.head().unwrap(), head);
    }
    let command = retain(direct_binding, "scope-test reply");
    let sequence = store.commit(&command).unwrap().sequence.unwrap();
    assert_eq!(
        store.commit(&command).unwrap().status,
        aelia_domain::CommitStatus::Duplicate
    );
    assert_eq!(store.read_retained(sequence).unwrap(), None);
    assert_eq!(store.read_scoped_retained(sequence, &group).unwrap(), None);
    assert_eq!(
        store
            .read_scoped_retained(sequence, &direct)
            .unwrap()
            .as_deref(),
        Some(
            "Canonical local presentation receipt: aelia displayed the message 'scope-test reply' for the synthetic test."
        )
    );
}

#[test]
fn canonical_admission_preserves_the_requested_primary_budget() {
    let entity = EntityId::new("aelia");
    let mut config = ControllerConfig::new(entity.clone(), 300_000);
    config.max_output_tokens = 65_536;
    let mut controller = Controller::boot(
        config,
        SqliteStore::in_memory(&entity).unwrap(),
        engine::Fixture(|request: &EngineRequest| {
            assert_eq!(request.max_output_tokens, 65_536);
            assert_eq!(request.deadline_unix_ms, 300_001);
            Ok(engine::complete(request, "fixture reply"))
        }),
    )
    .unwrap();
    let turn = controller
        .ingest_local_text(
            Some("eva"),
            Some("aelia"),
            "A synthetic request",
            "primary-budget",
            None,
            || 1,
        )
        .unwrap();
    assert_eq!(turn.status, LocalTurnStatus::EngineReply);
    let record = controller
        .store()
        .task(turn.task_id.unwrap())
        .unwrap()
        .unwrap();
    let budget = record.context.unwrap().budget;
    assert_eq!(budget.max_wall_ms, 300_000);
    assert_eq!(budget.max_output_tokens, 65_536);
}

#[test]
fn canonical_admission_still_refuses_over_budget_before_calling_the_engine() {
    let entity = EntityId::new("aelia");
    for (tokens, deadline) in [(65_537, 300_000), (65_536, 300_001)] {
        let mut config = ControllerConfig::new(entity.clone(), deadline);
        config.max_output_tokens = tokens;
        let mut controller = Controller::boot(
            config,
            SqliteStore::in_memory(&entity).unwrap(),
            no_call_engine(),
        )
        .unwrap();
        let before = controller.store().head().unwrap();
        assert!(matches!(
            controller.ingest_local_text(
                Some("eva"),
                Some("aelia"),
                "A synthetic request",
                "excess-budget",
                None,
                || 1
            ),
            Err(ControllerError::Task(TransitionError::InvalidBudget))
        ));
        assert_eq!(controller.store().head().unwrap(), before);
    }
}

#[test]
fn coordinator_pauses_and_fences_a_running_engine_without_waiting_for_its_reply() {
    use aelia::runtime::controller::LocalSubmission;
    use aelia::runtime::perception::PerceptionGateway;
    use std::sync::mpsc;
    use std::time::{Duration, Instant};
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let (requested, engine_request) = mpsc::sync_channel(1);
    let (release, held) = mpsc::sync_channel(1);
    let engine = engine::Fixture(move |request: &EngineRequest| {
        requested.send(request.attempt).unwrap();
        held.recv_timeout(Duration::from_secs(3)).unwrap();
        Ok(engine::complete(request, "late content must not escape"))
    });
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let controller =
        Controller::boot(ControllerConfig::new(entity.clone(), 5_000), store, engine).unwrap();
    let start = Instant::now();
    let (control, runner) = PerceptionGateway::new(controller)
        .start(move || start.elapsed().as_millis() as u64, |_, _| {})
        .unwrap();
    let submission = |id: &str| LocalSubmission {
        speaker: "speaker".into(),
        addressed: Some("aelia".into()),
        text: "synthetic request".into(),
        request_id: id.into(),
    };
    let response = control.submit_local(submission("held")).unwrap();
    let attempt = engine_request.recv_timeout(Duration::from_secs(2)).unwrap();
    control
        .pause()
        .unwrap()
        .recv_timeout(Duration::from_millis(500))
        .unwrap()
        .unwrap();
    let refused = control.submit_local(submission("during-pause")).unwrap();
    assert_eq!(
        refused.recv_timeout(Duration::from_millis(500)).unwrap(),
        Err(ControllerError::Paused)
    );
    let status = control
        .status()
        .unwrap()
        .recv_timeout(Duration::from_millis(500))
        .unwrap();
    assert_eq!(
        status.lifecycle,
        aelia_core::lifecycle::LifecycleState::Paused
    );
    assert!(!status.local_admission && !status.reasoning_admission);
    assert!(status.engine_inflight);
    assert_eq!(status.engine_active_task, Some(attempt.task_id));
    assert_eq!(status.local_refused, 1);
    let cancelled = control
        .cancel_task(attempt.task_id)
        .unwrap()
        .recv_timeout(Duration::from_millis(500))
        .unwrap()
        .unwrap();
    assert_eq!(cancelled, TaskState::Interrupted);
    let status = control
        .status()
        .unwrap()
        .recv_timeout(Duration::from_millis(500))
        .unwrap();
    assert!(status.engine_inflight);
    assert_eq!(status.engine_active_task, None);
    assert_eq!(
        response.recv_timeout(Duration::from_millis(500)).unwrap(),
        Err(ControllerError::Task(TransitionError::StaleAttempt))
    );
    release.send(()).unwrap();
    control
        .drain(Instant::now() + Duration::from_millis(500))
        .unwrap();
    assert!(!runner.join().unwrap().engine_inflight);
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    assert_eq!(
        store.task_state(attempt.task_id).unwrap(),
        Some(TaskState::Interrupted)
    );
    assert_eq!(store.engine_usage(attempt).unwrap(), None);
    assert!(
        store
            .participation_for_source("local:during-pause")
            .unwrap()
            .is_none()
    );
}

#[test]
fn coordinator_commits_local_observation_while_reasoning_is_held() {
    use aelia::runtime::controller::LocalSubmission;
    use aelia::runtime::perception::PerceptionGateway;
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    };
    use std::time::{Duration, Instant};

    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let (requested, started) = mpsc::sync_channel(1);
    let (release, held) = mpsc::sync_channel(1);
    let engine = engine::Fixture(move |request: &EngineRequest| {
        assert_eq!(request.attempt.task_id.0, 1, "extra reasoning dispatch");
        requested.send(request.attempt).unwrap();
        held.recv_timeout(Duration::from_secs(3)).unwrap();
        Ok(EngineResult::Completed {
            attempt: request.attempt,
            text: "superseded draft".into(),
            finish_reason: Some("stop".into()),
            usage_tokens: Some(55),
        })
    });
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let controller =
        Controller::boot(ControllerConfig::new(entity.clone(), 5_000), store, engine).unwrap();
    let clock = Arc::new(AtomicU64::new(1));
    let time = Arc::clone(&clock);
    let (control, runner) = PerceptionGateway::new(controller)
        .start(move || time.load(Ordering::Acquire), |_, _| {})
        .unwrap();
    let submit = |id: &str, recipient: &str, text: &str| {
        control
            .submit_chat(
                0,
                LocalSubmission {
                    speaker: "speaker".into(),
                    addressed: Some(recipient.into()),
                    text: text.into(),
                    request_id: id.into(),
                },
            )
            .unwrap()
    };
    let wait = Duration::from_millis(500);
    let pending = submit("held-turn", "aelia", "synthetic request");
    let attempt = started.recv_timeout(Duration::from_secs(2)).unwrap();
    let before = control.status().unwrap().recv_timeout(wait).unwrap();
    clock.store(2, Ordering::Release);
    let more_reasoning = submit("over-capacity", "aelia", "another synthetic question");
    let heard = submit("overheard", "someone-else", "cargo is building");
    let busy = more_reasoning.recv_timeout(wait);
    let heard = heard.recv_timeout(wait);
    let during = control.status().unwrap().recv_timeout(wait).unwrap();
    release.send(()).unwrap();
    let result = pending.recv_timeout(wait);
    control.drain(Instant::now() + wait).unwrap();
    let report = runner.join().unwrap();

    let heard = heard
        .expect("local observation was blocked by current inference")
        .unwrap();
    assert!(!report.engine_inflight);
    assert_eq!(heard.decision.outcome, DecisionOutcome::Observe);
    assert!(heard.task_id.is_none() && heard.local_output.is_none());
    assert!(heard.decision.grant_refs.is_empty());
    assert_eq!(
        busy.unwrap(),
        Err(ControllerError::Store(aelia_domain::CommitError::Busy))
    );
    assert!(during.local_admission && !during.reasoning_admission);
    assert_eq!(during.engine_active_task, Some(attempt.task_id));
    assert!(during.canonical.unwrap().state_revision > before.canonical.unwrap().state_revision);
    assert_eq!(
        result.unwrap(),
        Err(ControllerError::Task(TransitionError::StaleAttempt))
    );
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    assert!(
        store
            .participation_for_source("local:over-capacity")
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .participation_for_source("local:overheard")
            .unwrap()
            .unwrap()
            .sequence,
        heard.sequence
    );
    assert_eq!(store.read_retained(heard.sequence).unwrap(), None);
    assert_eq!(
        store.task_state(attempt.task_id).unwrap(),
        Some(TaskState::Interrupted)
    );
    assert_eq!(store.engine_usage(attempt).unwrap(), None);
}

#[test]
fn coordinator_distinguishes_settled_reply_empty_completion_failure_and_uncertainty() {
    use aelia::runtime::controller::LocalSubmission;
    use aelia::runtime::perception::PerceptionGateway;
    use aelia_domain::{AttemptRef, EngineFailure};
    use std::time::{Duration, Instant};

    let mut step = 0;
    let engine = engine::Fixture(move |request: &EngineRequest| {
        step += 1;
        Ok(match step {
            1 | 2 => EngineResult::Completed {
                attempt: request.attempt,
                text: if step == 1 { "fixture reply" } else { " \n" }.into(),
                finish_reason: None,
                usage_tokens: Some(if step == 1 { 17 } else { 0 }),
            },
            3 => EngineResult::Rejected {
                attempt: request.attempt,
                reason: "fixture rejection".into(),
            },
            4 => EngineResult::Completed {
                attempt: AttemptRef {
                    fence: request.attempt.fence + 1,
                    ..request.attempt
                },
                text: "draft from another fence".into(),
                finish_reason: None,
                usage_tokens: Some(900),
            },
            5..=7 => EngineResult::TerminalFailure {
                attempt: request.attempt,
                failure: [
                    EngineFailure::Exhausted,
                    EngineFailure::TimedOut,
                    EngineFailure::Cancelled,
                ][step - 5],
                usage_tokens: Some(25),
            },
            8 => EngineResult::TerminalFailure {
                attempt: AttemptRef {
                    fence: request.attempt.fence + 1,
                    ..request.attempt
                },
                failure: EngineFailure::Exhausted,
                usage_tokens: Some(900),
            },
            _ => panic!("unexpected execution"),
        })
    });
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let (control, runner) = PerceptionGateway::new(controller(store, engine))
        .start(|| 1, |_, _| {})
        .unwrap();
    let mut settlements = Vec::new();
    let did_not_complete = Some("Reasoning did not complete for the active attempt.");
    for (index, (status, output, usage_tokens, task_state, engine_error)) in [
        (
            LocalTurnStatus::EngineReply,
            Some("fixture reply"),
            Some(17),
            TaskState::Succeeded,
            None,
        ),
        (
            LocalTurnStatus::EngineNoOutput,
            None,
            Some(0),
            TaskState::Succeeded,
            None,
        ),
        (
            LocalTurnStatus::Failed,
            None,
            None,
            TaskState::Failed,
            did_not_complete,
        ),
        (
            LocalTurnStatus::Uncertain,
            None,
            None,
            TaskState::Interrupted,
            did_not_complete,
        ),
        (
            LocalTurnStatus::Failed,
            None,
            Some(25),
            TaskState::Failed,
            Some("generation_exhausted"),
        ),
        (
            LocalTurnStatus::Timeout,
            None,
            Some(25),
            TaskState::Failed,
            Some("provider_timeout"),
        ),
        (
            LocalTurnStatus::Fenced,
            None,
            Some(25),
            TaskState::Interrupted,
            Some("engine_cancelled"),
        ),
        (
            LocalTurnStatus::Uncertain,
            None,
            None,
            TaskState::Interrupted,
            did_not_complete,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let turn = control
            .submit_local(LocalSubmission {
                speaker: "eva".into(),
                addressed: Some("aelia".into()),
                text: "synthetic request".into(),
                request_id: format!("metric:{index}"),
            })
            .unwrap()
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        assert_eq!(turn.status, status);
        assert_eq!(turn.local_output.as_deref(), output);
        assert_eq!(turn.engine_error.as_deref(), engine_error);
        let measured = turn.engine_attempt.unwrap();
        assert!(measured.call_latency_us.is_some());
        assert_eq!(measured.usage_tokens, usage_tokens);
        settlements.push((
            AttemptRef {
                task_id: turn.task_id.unwrap(),
                attempt_id: measured.attempt_id,
                fence: measured.fence,
            },
            status,
            task_state,
            usage_tokens,
        ));
    }
    control
        .drain(Instant::now() + Duration::from_millis(500))
        .unwrap();
    assert!(!runner.join().unwrap().engine_inflight);
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let db = rusqlite::Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    let codes = [
        None,
        None,
        Some("engine_rejected"),
        Some("uncertain_completion"),
        Some("generation_exhausted"),
        Some("provider_timeout"),
        Some("engine_cancelled"),
        Some("uncertain_completion"),
    ];
    for ((attempt, status, task_state, tokens), code) in settlements.into_iter().zip(codes) {
        assert_eq!(
            store.task_state(attempt.task_id).unwrap(),
            Some(task_state),
            "{status:?}"
        );
        assert_eq!(
            store.engine_usage(attempt).unwrap(),
            Some(tokens),
            "{status:?}"
        );
        let diagnostic: (Option<String>, Option<String>, Option<String>) = db.query_row(
            "SELECT source_kind,verification,approved_text FROM events WHERE correlation_id=?1 OR task_attempt_ref=?1 ORDER BY sequence DESC LIMIT 1",
            [format!("{}:{}:{}", attempt.task_id.0, attempt.attempt_id, attempt.fence)],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).unwrap();
        assert_eq!(diagnostic.0.as_deref(), code.map(|_| "engine"));
        assert_eq!(diagnostic.1.as_deref(), code);
        assert!(diagnostic.2.is_none());
    }
}

#[test]
fn coordinator_timeout_does_not_count_a_late_completion_or_its_tokens() {
    use aelia::runtime::controller::LocalSubmission;
    use aelia::runtime::perception::PerceptionGateway;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Arc, mpsc};
    use std::time::{Duration, Instant};

    let (requested, engine_request) = mpsc::sync_channel(1);
    let (release, held) = mpsc::sync_channel(1);
    let engine = engine::Fixture(move |request: &EngineRequest| {
        requested
            .send((request.attempt, request.deadline_unix_ms))
            .unwrap();
        held.recv_timeout(Duration::from_secs(3)).unwrap();
        Ok(EngineResult::Completed {
            attempt: request.attempt,
            text: "late draft".into(),
            finish_reason: None,
            usage_tokens: Some(123),
        })
    });
    let timer = Arc::new(AtomicU64::new(1));
    let clock = Arc::clone(&timer);
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let (control, runner) = PerceptionGateway::new(controller(store, engine))
        .start(move || clock.load(Ordering::Relaxed), |_, _| {})
        .unwrap();
    let reply = control
        .submit_local(LocalSubmission {
            speaker: "eva".into(),
            addressed: Some("aelia".into()),
            text: "synthetic request".into(),
            request_id: "timed-out".into(),
        })
        .unwrap();
    let (attempt, deadline) = engine_request.recv_timeout(Duration::from_secs(2)).unwrap();
    timer.store(deadline, Ordering::Relaxed);
    assert_eq!(
        reply.recv_timeout(Duration::from_secs(2)).unwrap(),
        Err(ControllerError::Task(TransitionError::DeadlineExpired))
    );
    release.send(()).unwrap();
    control
        .drain(Instant::now() + Duration::from_millis(500))
        .unwrap();
    assert!(!runner.join().unwrap().engine_inflight);
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    assert_eq!(
        store.task_state(attempt.task_id).unwrap(),
        Some(TaskState::Interrupted)
    );
    assert_eq!(store.engine_usage(attempt).unwrap(), Some(None));
    let usage = store.engine_usage_metrics().unwrap();
    assert_eq!(
        (
            usage.engine_attempts,
            usage.unknown_usage_attempts,
            usage.known_tokens
        ),
        (1, 1, 0)
    );
}

#[test]
fn unsupported_engine_cancel_fences_the_attempt_and_records_interruption() {
    use aelia_domain::{AttemptResult, TaskCommand, TaskOutcome};
    let mut store = SqliteStore::in_memory(&EntityId::new("aelia")).unwrap();
    let TaskOutcome::Admitted(other) = store
        .task_command(TaskCommand::Admit {
            decision: "other".into(),
            deadline: 200,
            now: 1,
        })
        .unwrap()
    else {
        panic!()
    };
    let mut controller = controller(store, no_call_engine());
    let TaskOutcome::Claimed(other_attempt) = controller
        .local_task_command(TaskCommand::Claim {
            task: other,
            now: 1,
        })
        .unwrap()
    else {
        panic!()
    };
    assert!(
        controller
            .ingest_local_text(
                Some("speaker"),
                Some("aelia"),
                "synthetic request",
                "pending",
                Some(100),
                || 2
            )
            .is_err()
    );
    let pending = controller.last_decision().unwrap().decision_id.clone();
    let task = controller
        .store()
        .task_for_decision(&pending)
        .unwrap()
        .unwrap();
    controller
        .local_task_command(TaskCommand::Complete {
            attempt: other_attempt,
            result: AttemptResult::LocalComplete,
            now: 3,
        })
        .unwrap();
    let TaskOutcome::Claimed(stale) = controller
        .local_task_command(TaskCommand::Claim { task, now: 4 })
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(
        controller.cancel_cognition(task).unwrap(),
        TaskState::Interrupted
    );
    assert!(
        controller
            .local_task_command(TaskCommand::Complete {
                attempt: stale,
                result: AttemptResult::LocalComplete,
                now: 5
            })
            .is_err()
    );
    assert_eq!(
        controller.store().task_state(task).unwrap(),
        Some(TaskState::Interrupted)
    );
}

#[test]
fn reported_engine_usage_is_durable_and_fence_scoped() {
    fn measured(request: &EngineRequest) -> Result<EngineResult, ProviderError> {
        Ok(EngineResult::Completed {
            attempt: request.attempt,
            text: "measured".into(),
            finish_reason: None,
            usage_tokens: Some(17),
        })
    }
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut controller = controller(
        SqliteStore::open(dir.path(), &entity).unwrap(),
        engine::Fixture(measured),
    );
    let result = controller
        .ingest_local_text(
            Some("speaker"),
            Some("aelia"),
            "A synthetic request",
            "count",
            Some(100),
            || 1,
        )
        .unwrap();
    let task = controller
        .store()
        .task(result.task_id.unwrap())
        .unwrap()
        .unwrap();
    let attempt = aelia_domain::AttemptRef {
        task_id: task.id,
        attempt_id: task.attempt,
        fence: task.fence,
    };
    assert_eq!(result.status, LocalTurnStatus::EngineReply);
    let measured = result.engine_attempt.unwrap();
    assert_eq!(measured.attempt_id, attempt.attempt_id);
    assert_eq!(measured.fence, attempt.fence);
    assert!(measured.call_latency_us.is_some());
    assert_eq!(measured.usage_tokens, Some(17));
    assert_eq!(
        controller.store().engine_usage(attempt).unwrap(),
        Some(measured.usage_tokens)
    );
    drop(controller);
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    assert_eq!(store.engine_usage(attempt).unwrap(), Some(Some(17)));
    assert_eq!(
        store
            .engine_usage(aelia_domain::AttemptRef {
                fence: attempt.fence + 1,
                ..attempt
            })
            .unwrap(),
        None
    );
}

#[test]
fn durable_observation_has_a_decision_but_no_attempt_or_content_event() {
    let temp = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut controller = controller(
        SqliteStore::open(temp.path(), &entity).unwrap(),
        no_call_engine(),
    );
    let observation = controller
        .ingest_local_text(
            Some("eva"),
            Some("someone-else"),
            "private transient text",
            "fixture-heard",
            Some(20),
            || 1,
        )
        .unwrap();
    assert_eq!(observation.decision.outcome, DecisionOutcome::Observe);
    assert!(observation.task_id.is_none());
    assert_eq!(controller.store().head().unwrap().sequence, 1);
    assert_eq!(
        controller
            .store()
            .read_retained(observation.sequence)
            .unwrap(),
        None
    );
    assert_eq!(
        controller
            .store()
            .participation(&observation.decision.decision_id)
            .unwrap()
            .unwrap()
            .decision,
        observation.decision
    );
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
        panic!("admit")
    };
    let mut controller = controller(store, reply_engine());
    let TaskOutcome::Claimed(attempt) = controller
        .local_task_command(TaskCommand::Claim {
            task: first,
            now: 1,
        })
        .unwrap()
    else {
        panic!("claim")
    };
    let ingest = |controller: &mut Controller<TestEngine>, now, deadline| {
        controller.ingest_local_text(
            Some("eva"),
            Some("aelia"),
            "Synthetic reasoning",
            "queued",
            Some(deadline),
            || now,
        )
    };
    assert!(ingest(&mut controller, 2, 20).is_err());
    controller
        .local_task_command(TaskCommand::Complete {
            attempt,
            result: AttemptResult::LocalComplete,
            now: 3,
        })
        .unwrap();
    assert!(ingest(&mut controller, 4, 21).is_err());
    let turn = ingest(&mut controller, 4, 20).unwrap();
    assert_eq!(turn.local_output.as_deref(), Some("fixture reply"));
}

#[test]
fn elapsed_engine_deadline_never_releases_a_local_draft() {
    let temp = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut controller = controller(
        SqliteStore::open(temp.path(), &entity).unwrap(),
        reply_engine(),
    );
    let mut times = [1, 5].into_iter();
    assert_eq!(
        controller.ingest_local_text(
            Some("eva"),
            Some("aelia"),
            "Synthetic reasoning",
            "late",
            Some(5),
            || times.next().unwrap()
        ),
        Err(ControllerError::Task(TransitionError::DeadlineExpired))
    );
    let decision = &controller.last_decision().unwrap().decision_id;
    let task = controller
        .store()
        .task_for_decision(decision)
        .unwrap()
        .unwrap();
    assert_eq!(
        controller.store().task_state(task).unwrap(),
        Some(TaskState::Expired)
    );
}

type TestEngine = engine::Fixture<fn(&EngineRequest) -> Result<EngineResult, ProviderError>>;

fn reply_engine() -> TestEngine {
    engine::Fixture(|request| Ok(engine::complete(request, "fixture reply")))
}

fn no_call_engine() -> TestEngine {
    engine::Fixture(|_| panic!("engine must not run"))
}
