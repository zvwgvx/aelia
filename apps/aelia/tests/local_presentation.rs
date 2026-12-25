mod support;

#[path = "support/engine.rs"]
mod engine;

use aelia::{
    runtime::controller::{
        Controller, ControllerConfig, ControllerError, DisabledEngine, IngestOutcome,
        LocalSubmission,
    },
    runtime::perception::{GatewayControl, PerceptionGateway},
};
use aelia_core::tasks::TransitionError;
use aelia_domain::{
    ActorId, Audience, DecisionOutcome, DecisionReason, EnginePort, EngineRequest, EngineResult,
    EntityId, LocalTerminal, ParticipationDecision, PerceptionConfig, TaskState,
};
use aelia_infra::storage::{
    ActionGateway, DeliveryError, LocalPresentationDraft, ParticipationCommit, SqliteStore,
};
use rusqlite::{Connection, OpenFlags};
use std::{
    io::{self, Write},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    time::{Duration, Instant},
};

const WAIT: Duration = Duration::from_secs(2);
const TERMINAL: LocalTerminal = LocalTerminal(9);

fn boot<E: EnginePort>(path: &Path, engine: E, now: u64) -> Controller<E> {
    let entity = EntityId::new("aelia");
    Controller::boot_at(
        ControllerConfig::new(entity.clone(), 1_000),
        SqliteStore::open(path, &entity).unwrap(),
        engine,
        now,
    )
    .unwrap()
}

fn submit(control: &GatewayControl, request: &str, addressed: &str, text: &str) -> IngestOutcome {
    control
        .submit_terminal(
            TERMINAL,
            true,
            LocalSubmission {
                speaker: "sora".into(),
                addressed: Some(addressed.into()),
                text: text.into(),
                request_id: request.into(),
            },
        )
        .unwrap()
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap()
}

fn reader(path: &Path) -> Connection {
    Connection::open_with_flags(
        path.join("canonical.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap()
}

fn delivery(conn: &Connection, id: u64) -> (String, Option<i64>, Option<i64>, String, String) {
    conn.query_row(
        "SELECT p.state,p.dispatch_sequence,p.receipt_sequence,t.state,o.status
        FROM local_presentations p JOIN tasks t ON t.task_id=p.task_id
        JOIN outbox o ON o.source_sequence=p.delivery_id AND o.destination='local_presentation'
        WHERE p.delivery_id=?1",
        [i64::try_from(id).unwrap()],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )
    .unwrap()
}

#[test]
fn semantic_focus_is_adopted_only_by_the_fenced_terminal_claim() {
    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut config = ControllerConfig::new(entity.clone(), 1_000);
    config.semantic_dialogue = true;
    let engine = engine::Fixture(|request: &EngineRequest| {
        Ok(engine::complete(
            request,
            r#"{"meaning":"request","reply":"Sketch the shape first.","topic":{"label":"mapmaking","priority":"substantive"}}"#,
        ))
    });
    let controller = Controller::boot_at(
        config,
        SqliteStore::open(dir.path(), &entity).unwrap(),
        engine,
        0,
    )
    .unwrap();
    let (control, runner) = PerceptionGateway::new(controller)
        .start(|| 1, |_, _| {})
        .unwrap();
    let answer = submit(
        &control,
        "paper-map",
        "aelia",
        "What is the first step to draw a map?",
    );
    let intent = answer.presentation.unwrap();
    let conn = reader(dir.path());
    let adoption = || {
        conn.query_row(
            "SELECT count(*) FROM events WHERE source_kind='semantic_attention'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(adoption(), 0);
    let reply = answer.local_output.unwrap();
    let wrong = control
        .claim_presentation(intent.delivery_id, LocalTerminal(10), reply.clone())
        .unwrap()
        .recv_timeout(WAIT)
        .unwrap();
    assert!(wrong.is_err());
    assert_eq!(adoption(), 0);
    let claim = control
        .claim_presentation(intent.delivery_id, TERMINAL, reply)
        .unwrap()
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap();
    assert_eq!(adoption(), 1);
    let (base, revision, attempt, context, cause): (i64, i64, String, String, String) = conn.query_row(
        "SELECT base_state_revision,state_revision,task_attempt_ref,context_ref,causation_id FROM events WHERE source_kind='semantic_attention'",
        [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)),
    ).unwrap();
    assert_eq!((base, revision), (0, 1));
    assert_eq!(
        attempt,
        format!(
            "{}:{}:{}",
            intent.attempt.task_id.0, intent.attempt.attempt_id, intent.attempt.fence
        )
    );
    assert_eq!(Some(context), answer.decision.context_ref);
    assert_eq!(cause, format!("aelia:{}", answer.sequence));
    let mut bytes = Vec::new();
    let (rendered, completion) = claim.render(&mut bytes, |out, text| writeln!(out, "{text}"));
    rendered.unwrap();
    assert_eq!(bytes, b"Sketch the shape first.\n");
    assert!(
        control
            .record_presentation(completion, Some(TERMINAL.0))
            .unwrap()
            .recv_timeout(WAIT)
            .unwrap()
            .unwrap()
            .is_some()
    );
    let focus: String = conn
        .query_row(
            "SELECT json_extract(payload,'$.attention.focus_topic') FROM cognitive_state",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(focus, "mapmaking");
    control.drain(Instant::now() + WAIT).unwrap();
    runner.join().unwrap();
}

#[test]
fn reasoning_attention_stays_in_the_exact_conversation_after_restart() {
    use aelia::runtime::cognition::decision::{LocalAudience, LocalTopology};

    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let mut config = ControllerConfig::new(entity.clone(), 1_000);
    config.semantic_dialogue = true;
    let turn = |control: &GatewayControl, terminal, id, speaker: &str, topology, text: &str| {
        let submission = LocalSubmission {
            speaker: speaker.into(),
            addressed: Some("aelia".into()),
            text: text.into(),
            request_id: format!("attention:{id}"),
        };
        let answer = match topology {
            Some(topology) => {
                control.submit_nonconfidential_turn(terminal, submission, topology, None)
            }
            None => control.submit_terminal(terminal, true, submission),
        }
        .unwrap()
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap();
        let claim = control
            .claim_presentation(
                answer.presentation.unwrap().delivery_id,
                terminal,
                answer.local_output.unwrap(),
            )
            .unwrap()
            .recv_timeout(WAIT)
            .unwrap()
            .unwrap();
        let (rendered, receipt) =
            claim.render(&mut Vec::new(), |out, text| writeln!(out, "{text}"));
        rendered.unwrap();
        assert!(
            control
                .record_presentation(receipt, Some(terminal.0))
                .unwrap()
                .recv_timeout(WAIT)
                .unwrap()
                .unwrap()
                .is_some()
        );
    };
    let direct = LocalTopology {
        conversation: Some("same-label".into()),
        audience: LocalAudience::Direct,
        reply_to: None,
    };
    let group = LocalTopology {
        audience: LocalAudience::Group,
        ..direct.clone()
    };
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let fixture = engine::Fixture(|request: &EngineRequest| {
        Ok(engine::complete(
            request,
            r#"{"meaning":"request","reply":"fixture reply","topic":{"label":"private-lantern","priority":"substantive"}}"#,
        ))
    });
    let controller = Controller::boot_at(config.clone(), store, fixture, 0).unwrap();
    let (control, runner) = PerceptionGateway::new(controller)
        .start(|| 1, |_, _| {})
        .unwrap();
    let terminal = control
        .attach_terminal()
        .unwrap()
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap()
        .terminal;
    turn(
        &control,
        terminal,
        1,
        "fern",
        Some(direct.clone()),
        "Discuss an item.",
    );
    control.drain(Instant::now() + WAIT).unwrap();
    runner.join().unwrap();

    let (seen, requests) = mpsc::channel();
    let fixture = engine::Fixture(move |request: &EngineRequest| {
        seen.send((
            request.system_prompt.clone().unwrap(),
            request.prompt.clone(),
        ))
        .unwrap();
        Ok(engine::complete(
            request,
            r#"{"meaning":"request","reply":"fixture reply","topic":null}"#,
        ))
    });
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    let controller = Controller::boot_at(config, store, fixture, 2).unwrap();
    let (control, runner) = PerceptionGateway::new(controller)
        .start(|| 2, |_, _| {})
        .unwrap();
    let terminal = control
        .attach_terminal()
        .unwrap()
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap()
        .terminal;
    for (id, speaker, topology) in [
        (2, "fern", Some(group)),
        (3, "reed", Some(direct.clone())),
        (4, "fern", None),
        (5, "fern", Some(direct)),
    ] {
        turn(
            &control,
            terminal,
            id,
            speaker,
            topology,
            "Continue, please.",
        );
    }
    control.drain(Instant::now() + WAIT).unwrap();
    runner.join().unwrap();

    for audience in ["group", "different peer", "unscoped"] {
        let (system, prompt) = requests.recv_timeout(WAIT).unwrap();
        assert!(
            !system.contains("private-lantern") && !prompt.contains("private-lantern"),
            "attention crossed into {audience}"
        );
    }
    let (system, prompt) = requests.recv_timeout(WAIT).unwrap();
    assert!(system.contains("focus=private-lantern"));
    assert!(system.contains("tracked_topics=private-lantern:"));
    assert!(!prompt.contains("Discuss an item."));
}

#[test]
fn typed_affect_and_attention_commit_together_after_terminal_claim() {
    use aelia_domain::{ReasoningEffort, RouteConfig, RouteId, SecretRef};
    use aelia_infra::inference::gateway::{GatewayEndpoint, LlmGateway, OpenAiRoute};
    use std::io::{BufRead, BufReader, Read};
    use std::net::TcpListener;

    let dir = support::private_temp();
    let key = dir.path().join("fixture-key");
    std::fs::write(&key, "loopback-test-key").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let route = RouteConfig {
        enabled: true,
        model: Some("affect-fixture".into()),
        base_url: Some(format!("http://{}/v1", listener.local_addr().unwrap())),
        secret_ref: SecretRef::File(key.to_str().unwrap().into()),
        context_tokens: Some(16_384),
        max_output_tokens: Some(4_096),
        structured_output: true,
        deadline_ms: 1_000,
        ..RouteConfig::default()
    };
    let endpoint = GatewayEndpoint::start(
        LlmGateway::new(
            [OpenAiRoute {
                id: RouteId::AffectEvaluate,
                config: &route,
                reasoning: ReasoningEffort::Medium,
                developer_role: false,
            }],
            false,
        )
        .unwrap(),
        0,
        vec![],
    )
    .unwrap();
    listener.set_nonblocking(true).unwrap();
    let fixture = std::thread::spawn(move || {
        let deadline = Instant::now() + WAIT;
        let (mut socket, _) = loop {
            match listener.accept() {
                Ok(peer) => break peer,
                Err(error)
                    if error.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(error) => panic!("affect request was not received: {error}"),
            }
        };
        socket.set_nonblocking(false).unwrap();
        socket.set_read_timeout(Some(WAIT)).unwrap();
        let mut reader = BufReader::new(&mut socket);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert_eq!(line.trim(), "POST /v1/chat/completions HTTP/1.1");
        let mut length = None;
        loop {
            line.clear();
            assert!(reader.read_line(&mut line).unwrap() > 0);
            if line == "\r\n" {
                break;
            }
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = Some(value.trim().parse::<usize>().unwrap());
            }
        }
        let mut bytes = vec![0; length.unwrap()];
        reader.read_exact(&mut bytes).unwrap();
        let request: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(request["model"], "affect-fixture");
        assert_eq!(request["messages"].as_array().unwrap().len(), 2);
        assert_eq!(
            request["messages"][1]["content"],
            "I'm thrilled I finished the map!"
        );
        assert_eq!(request["reasoning_effort"], "medium");
        assert_eq!(request["max_tokens"], 4_096);
        assert_eq!(request["response_format"]["json_schema"]["strict"], true);
        assert!(request.get("tools").is_none());
        let body = serde_json::json!({
            "id":"completion", "model":"affect-fixture", "choices":[{"index":0,"finish_reason":"stop",
              "message":{"role":"assistant","content":r#"{"valence":"positive","activation":"activating"}"#}}]
        }).to_string();
        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
    });
    let entity = EntityId::new("aelia");
    let mut config = ControllerConfig::new(entity.clone(), 5_000);
    config.semantic_dialogue = true;
    let (engine_started, started) = mpsc::channel();
    let (finish_engine, finish) = mpsc::sync_channel(1);
    let mut finish = Some(finish);
    let engine = engine::Fixture(move |request: &EngineRequest| {
        if let Some(finish) = finish.take() {
            engine_started.send(request.attempt).unwrap();
            finish.recv_timeout(WAIT).unwrap();
        }
        Ok(engine::complete(
            request,
            r#"{"meaning":"conversation","reply":"That's great news.","topic":{"label":"mapmaking","priority":"substantive"}}"#,
        ))
    });
    let controller = Controller::boot_at(
        config,
        SqliteStore::open(dir.path(), &entity).unwrap(),
        engine,
        0,
    )
    .unwrap();
    let mut gateway = PerceptionGateway::new(controller);
    gateway
        .configure_affect(
            endpoint.library(),
            "affect-fixture".into(),
            Duration::from_secs(1),
        )
        .unwrap();
    let (control, runner) = gateway.start(|| 1, |_, _| {}).unwrap();
    let terminal = control
        .attach_terminal()
        .unwrap()
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap();
    let submit = |request_id: &str, text: &str| {
        control
            .submit_terminal(
                terminal.terminal,
                true,
                LocalSubmission {
                    speaker: "sora".into(),
                    addressed: Some("aelia".into()),
                    text: text.into(),
                    request_id: request_id.into(),
                },
            )
            .unwrap()
    };
    let cancelled = submit(
        "affect-cancelled-turn",
        "This cancelled observation must stay local.",
    );
    let attempt = started.recv_timeout(WAIT).unwrap();
    assert_eq!(
        control
            .cancel_task(attempt.task_id)
            .unwrap()
            .recv_timeout(WAIT)
            .unwrap()
            .unwrap(),
        TaskState::Interrupted
    );
    finish_engine.send(()).unwrap();
    assert!(matches!(
        cancelled.recv_timeout(WAIT).unwrap(),
        Err(ControllerError::Task(TransitionError::StaleAttempt))
    ));
    let reply = submit("affect-fixture-turn", "I'm thrilled I finished the map!")
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap();
    fixture.join().unwrap();
    let conn = reader(dir.path());
    let projection = || {
        conn.query_row(
        "SELECT json_extract(payload,'$.affect.valence'),json_extract(payload,'$.affect.arousal'),json_extract(payload,'$.attention.focus_topic') FROM cognitive_state", [],
        |row| Ok((row.get::<_,f64>(0)?,row.get::<_,f64>(1)?,row.get::<_,Option<String>>(2)?)),
    ).unwrap()
    };
    assert_eq!(projection(), (0.0, 0.0, None));
    let intent = reply.presentation.unwrap();
    let text = reply.local_output.unwrap();
    assert!(
        control
            .claim_presentation(intent.delivery_id, TERMINAL, text.clone())
            .unwrap()
            .recv_timeout(WAIT)
            .unwrap()
            .is_err()
    );
    assert_eq!(projection(), (0.0, 0.0, None));
    let claim = control
        .claim_presentation(intent.delivery_id, terminal.terminal, text)
        .unwrap()
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap();
    let (valence, arousal, focus) = projection();
    assert!((valence - 0.08).abs() < 1e-6 && (arousal - 0.06).abs() < 1e-6);
    assert_eq!(focus.as_deref(), Some("mapmaking"));
    let (base, revision, context, cause): (i64, i64, String, String) = conn.query_row(
        "SELECT base_state_revision,state_revision,context_ref,causation_id FROM events WHERE source_kind='semantic_affect'",
        [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)),
    ).unwrap();
    assert_eq!((base, revision), (0, 1));
    assert_eq!(Some(context), reply.decision.context_ref);
    assert_eq!(cause, format!("aelia:{}", reply.sequence));
    let (rendered, completion) = claim.render(&mut Vec::new(), |out, text| writeln!(out, "{text}"));
    rendered.unwrap();
    assert!(
        control
            .record_presentation(completion, Some(terminal.terminal.0))
            .unwrap()
            .recv_timeout(WAIT)
            .unwrap()
            .unwrap()
            .is_some()
    );
    control.drain(Instant::now() + WAIT).unwrap();
    runner.join().unwrap();
}

#[test]
fn engine_reply_waits_for_dispatch_and_actual_flush_without_blocking_control() {
    let dir = support::private_temp();
    let (seen, prompts) = mpsc::channel();
    let engine = engine::Fixture(move |request: &EngineRequest| {
        seen.send(request.prompt.clone()).unwrap();
        let mut result = engine::complete(request, "Drill completed");
        if let EngineResult::Completed { usage_tokens, .. } = &mut result {
            *usage_tokens = Some(179);
        }
        Ok(result)
    });
    let (control, runner) = PerceptionGateway::new(boot(dir.path(), engine, 0))
        .start(|| 1, |_, _| {})
        .unwrap();
    let mut first = submit(
        &control,
        "first",
        "aelia",
        "synthetic request: report the drill",
    );
    let intent = first.presentation.take().unwrap();
    let conn = reader(dir.path());
    let id = intent.delivery_id.0;
    assert_eq!(first.task_id, Some(intent.attempt.task_id));
    assert_eq!(first.engine_attempt.unwrap().usage_tokens, Some(179));
    assert_eq!(
        delivery(&conn, id),
        (
            "pending".into(),
            None,
            None,
            "waiting_delivery".into(),
            "pending".into()
        )
    );
    assert!(
        !prompts
            .recv_timeout(WAIT)
            .unwrap()
            .contains("Drill completed")
    );
    let claim = control
        .claim_presentation(
            intent.delivery_id,
            TERMINAL,
            first.local_output.take().unwrap(),
        )
        .unwrap()
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap();
    let (state, dispatch, receipt, task, _) = delivery(&conn, id);
    assert_eq!(
        (state.as_str(), task.as_str(), receipt),
        ("dispatched", "waiting_delivery", None)
    );
    assert!(dispatch.unwrap() > i64::try_from(id).unwrap());
    let (at_flush, entered) = mpsc::sync_channel(0);
    let (release, released) = mpsc::sync_channel(0);
    struct HeldFlush(mpsc::SyncSender<()>, mpsc::Receiver<()>, Vec<u8>);
    impl Write for HeldFlush {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.2.write(bytes)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.0.send(()).map_err(io::Error::other)?;
            self.1.recv_timeout(WAIT).map_err(io::Error::other)
        }
    }
    let presenter = std::thread::spawn(move || {
        let mut writer = HeldFlush(at_flush, released, Vec::new());
        let (result, completion) =
            claim.render(&mut writer, |writer, text| writeln!(writer, "{text}"));
        assert_eq!(writer.2, b"Drill completed\n");
        (result, completion)
    });
    entered.recv_timeout(WAIT).unwrap();
    let status = control
        .status()
        .unwrap()
        .recv_timeout(Duration::from_millis(500))
        .unwrap();
    assert!(!status.engine_inflight);
    let overheard = submit(&control, "overheard", "tavi", "weather report");
    assert!(overheard.local_output.is_none());
    assert_eq!(delivery(&conn, id).2, None);
    let unflushed = submit(
        &control,
        "unflushed",
        "aelia",
        "synthetic request: what was your last reply?",
    );
    assert!(
        !prompts
            .recv_timeout(WAIT)
            .unwrap()
            .contains("Drill completed")
    );
    assert!(unflushed.presentation.is_some());
    assert_eq!(
        control
            .cancel_task(intent.attempt.task_id)
            .unwrap()
            .recv_timeout(WAIT)
            .unwrap()
            .unwrap(),
        TaskState::Cancelled
    );
    release.send(()).unwrap();
    let (result, completion) = presenter.join().unwrap();
    result.unwrap();
    let receipt = control
        .record_presentation(completion, Some(TERMINAL.0))
        .unwrap()
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(receipt.delivery_id, id);
    assert_eq!(
        delivery(&conn, id),
        (
            "acknowledged".into(),
            dispatch,
            Some(receipt.sequence as i64),
            "cancelled".into(),
            "succeeded".into()
        )
    );
    let _ = submit(
        &control,
        "flushed",
        "aelia",
        "synthetic request: recall the previous reply",
    );
    assert!(
        prompts
            .recv_timeout(WAIT)
            .unwrap()
            .contains("Drill completed")
    );
    assert!(matches!(
        control
            .claim_presentation(intent.delivery_id, TERMINAL, "Drill completed".into())
            .unwrap()
            .recv_timeout(WAIT)
            .unwrap(),
        Err(ControllerError::Task(TransitionError::StaleAttempt))
    ));
    control.drain(Instant::now() + WAIT).unwrap();
    assert_eq!(runner.join().unwrap().local_presentation_errors, 0);
    let controller = boot(dir.path(), DisabledEngine, 2);
    assert_eq!(
        controller
            .store()
            .task_state(intent.attempt.task_id)
            .unwrap(),
        Some(TaskState::Cancelled)
    );
    assert_eq!(
        controller.store().engine_usage(intent.attempt).unwrap(),
        Some(Some(179))
    );
    assert_eq!(
        controller.store().read_retained(receipt.sequence).unwrap(),
        None
    );
}

#[test]
fn wrong_terminal_payload_cancel_and_expiry_cannot_dispatch() {
    let dir = support::private_temp();
    let now = Arc::new(AtomicU64::new(1));
    let clock = Arc::clone(&now);
    let (control, runner) = PerceptionGateway::new(boot(dir.path(), DisabledEngine, 0))
        .start(move || clock.load(Ordering::Acquire), |_, _| {})
        .unwrap();
    let conn = reader(dir.path());
    let first = submit(&control, "first", "aelia", "hello")
        .presentation
        .unwrap();
    let other = LocalTerminal(10);
    assert!(
        control
            .claim_presentation(first.delivery_id, other, "Hello.".into())
            .unwrap()
            .recv_timeout(WAIT)
            .unwrap()
            .is_err()
    );
    assert_eq!(delivery(&conn, first.delivery_id.0).0, "pending");
    assert!(
        control
            .claim_presentation(first.delivery_id, TERMINAL, "different text".into())
            .unwrap()
            .recv_timeout(WAIT)
            .unwrap()
            .is_err()
    );
    assert_eq!(
        delivery(&conn, first.delivery_id.0),
        (
            "pending".into(),
            None,
            None,
            "waiting_delivery".into(),
            "pending".into()
        )
    );
    let second = submit(&control, "second", "aelia", "hello")
        .presentation
        .unwrap();
    assert_eq!(
        control
            .cancel_task(second.attempt.task_id)
            .unwrap()
            .recv_timeout(WAIT)
            .unwrap()
            .unwrap(),
        TaskState::Cancelled
    );
    assert!(matches!(
        control
            .claim_presentation(second.delivery_id, TERMINAL, "Hello.".into())
            .unwrap()
            .recv_timeout(WAIT)
            .unwrap(),
        Err(ControllerError::Task(TransitionError::StaleAttempt))
    ));
    assert_eq!(delivery(&conn, second.delivery_id.0).1, None);
    let third = submit(&control, "third", "aelia", "hello")
        .presentation
        .unwrap();
    now.store(third.deadline, Ordering::Release);
    assert!(
        control
            .claim_presentation(third.delivery_id, TERMINAL, "Hello.".into())
            .unwrap()
            .recv_timeout(WAIT)
            .unwrap()
            .is_err()
    );
    assert_eq!(delivery(&conn, third.delivery_id.0).1, None);
    control.drain(Instant::now() + WAIT).unwrap();
    runner.join().unwrap();
}

#[test]
fn renderer_flush_failure_is_uncertain_and_never_replayed() {
    let dir = support::private_temp();
    let (control, runner) = PerceptionGateway::new(boot(dir.path(), DisabledEngine, 0))
        .start(|| 1, |_, _| {})
        .unwrap();
    let intent = submit(&control, "test-flush", "aelia", "hello")
        .presentation
        .unwrap();
    let claim = control
        .claim_presentation(intent.delivery_id, TERMINAL, "Hello.".into())
        .unwrap()
        .recv_timeout(WAIT)
        .unwrap()
        .unwrap();
    struct BrokenFlush(Vec<u8>);
    impl Write for BrokenFlush {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.write(bytes)
        }
        fn flush(&mut self) -> io::Result<()> {
            Err(io::ErrorKind::BrokenPipe.into())
        }
    }
    let mut writer = BrokenFlush(Vec::new());
    let (result, completion) = claim.render(&mut writer, |writer, text| writeln!(writer, "{text}"));
    assert_eq!(writer.0, b"Hello.\n");
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert!(
        control
            .record_presentation(completion, Some(TERMINAL.0))
            .unwrap()
            .recv_timeout(WAIT)
            .unwrap()
            .unwrap()
            .is_none()
    );
    control.drain(Instant::now() + WAIT).unwrap();
    assert_eq!(runner.join().unwrap().local_presentation_errors, 1);
    let store = boot(dir.path(), DisabledEngine, 2).into_store();
    let conn = reader(dir.path());
    let (state, dispatch, receipt, task, job) = delivery(&conn, intent.delivery_id.0);
    assert!(dispatch.is_some());
    assert_eq!(
        (state.as_str(), receipt, task.as_str(), job.as_str()),
        ("uncertain", None, "interrupted", "uncertain")
    );
    assert_eq!(store.canonical_metrics().unwrap().uncertain_deliveries, 1);
    let (control, runner) = PerceptionGateway::new(
        Controller::boot(
            ControllerConfig::new(EntityId::new("aelia"), 1_000),
            store,
            DisabledEngine,
        )
        .unwrap(),
    )
    .start(|| 2, |_, _| {})
    .unwrap();
    let duplicate = submit(&control, "test-flush", "aelia", "hello");
    assert!(duplicate.local_output.is_none() && duplicate.presentation.is_none());
    control.drain(Instant::now() + WAIT).unwrap();
    runner.join().unwrap();
    assert_eq!(delivery(&conn, intent.delivery_id.0).2, None);
}

fn greeting(store: &mut SqliteStore, id: &str, grants: Vec<String>) {
    let (state_revision, identity_revision) = store.current_revisions().unwrap();
    let decision = ParticipationDecision {
        decision_id: id.into(),
        trigger_refs: vec![],
        context_ref: None,
        state_revision,
        identity_revision,
        outcome: DecisionOutcome::Respond,
        reason: DecisionReason::LocalGreeting,
        recipient: Some(ActorId::new("sora")),
        audience: Audience::Group,
        rationale_factors: vec![],
        evidence_refs: vec![],
        needs_reasoning: false,
        revisit_at: None,
        expiry: Some(1_001),
        grant_refs: grants,
    };
    let snapshot = store.state_snapshot().unwrap();
    store
        .commit_participation(ParticipationCommit {
            decision: &decision,
            proposal: None,
            snapshot: &snapshot,
            cognition: &aelia::runtime::controller::default_cognition_config(),
            now_ms: 1,
            source_key: Some(id),
            message: None,
            policy_revision: None,
            closes_defer: None,
            reviewed_goal: None,
            task_deadline: None,
            task_budget: None,
            checkpoint: None,
        })
        .unwrap();
}

#[test]
fn claim_write_failure_rolls_back_and_restart_never_replays_pending_or_dispatched_payloads() {
    let dir = support::private_temp();
    let mut store = boot(dir.path(), DisabledEngine, 0).into_store();
    let config = PerceptionConfig::default();
    let prepare = |store: &mut SqliteStore, id| {
        ActionGateway::new(store, &config).prepare_local(
            LocalPresentationDraft {
                decision_id: id,
                terminal: TERMINAL,
                text: "Hello.",
                engine: None,
            },
            1,
        )
    };
    greeting(&mut store, "no-grant", vec![]);
    assert_eq!(prepare(&mut store, "no-grant"), Err(DeliveryError::Denied));
    greeting(&mut store, "pending", vec![TERMINAL.grant_ref()]);
    let pending = prepare(&mut store, "pending").unwrap();
    assert_eq!(prepare(&mut store, "pending").unwrap(), pending);
    let conn = Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    conn.execute_batch("CREATE TRIGGER refuse_presentation_claim BEFORE UPDATE OF status ON outbox
        WHEN NEW.destination='local_presentation' AND NEW.status='uncertain' BEGIN SELECT RAISE(ABORT,'fixture'); END;").unwrap();
    let head = store.head().unwrap();
    assert!(matches!(
        ActionGateway::new(&mut store, &config).claim_local(
            pending.delivery_id,
            TERMINAL,
            "Hello.".into(),
            2
        ),
        Err(DeliveryError::Store(_))
    ));
    assert_eq!(store.head().unwrap(), head);
    assert_eq!(
        delivery(&conn, pending.delivery_id.0),
        (
            "pending".into(),
            None,
            None,
            "waiting_delivery".into(),
            "pending".into()
        )
    );
    conn.execute_batch("DROP TRIGGER refuse_presentation_claim;")
        .unwrap();
    greeting(&mut store, "dispatched", vec![TERMINAL.grant_ref()]);
    let dispatched = prepare(&mut store, "dispatched").unwrap();
    let claim = ActionGateway::new(&mut store, &config)
        .claim_local(dispatched.delivery_id, TERMINAL, "Hello.".into(), 2)
        .unwrap();
    let mut output = Vec::new();
    let (result, completion) = claim.render(&mut output, |writer, text| {
        writer.write_all(text.as_bytes())
    });
    result.unwrap();
    assert_eq!(output, b"Hello.");
    drop(store);
    let mut store = boot(dir.path(), DisabledEngine, 3).into_store();
    assert_eq!(
        delivery(&conn, pending.delivery_id.0),
        (
            "cancelled".into(),
            None,
            None,
            "cancelled".into(),
            "suppressed".into()
        )
    );
    let (state, dispatch, receipt, task, job) = delivery(&conn, dispatched.delivery_id.0);
    assert!(dispatch.is_some());
    assert_eq!(
        (state.as_str(), receipt, task.as_str(), job.as_str()),
        ("uncertain", None, "interrupted", "uncertain")
    );
    let mut gateway = ActionGateway::new(&mut store, &config);
    assert!(matches!(
        gateway.record_local_render(completion, 3),
        Err(DeliveryError::Denied)
    ));
    for id in [pending.delivery_id, dispatched.delivery_id] {
        assert!(matches!(
            gateway.claim_local(id, TERMINAL, "Hello.".into(), 3),
            Err(DeliveryError::NotPending)
        ));
    }
}
