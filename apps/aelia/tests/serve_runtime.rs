mod support;

use aelia_core::goals::GoalState;
use aelia_domain::EntityId;
use aelia_infra::storage::{GoalSpec, SqliteStore};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[test]
fn chat_and_serve_refuse_the_same_unverified_provider_configuration() {
    for (provider, expected) in [
        (
            "[engine.routes.\"agent.primary\"]\nenabled=true\napi_key_ref='env:TEST_ENGINE_KEY'\n",
            "agent.primary model must be nvidia/qwen/qwen4-35b-a3b",
        ),
        (
            "[memory.hindsight]\nenabled=true\napi_key_ref='env:TEST_MEMORY_KEY'\n",
            "memory.hindsight.base_url is required",
        ),
    ] {
        let dir = support::private_temp();
        let config = dir.path().join("runtime.toml");
        std::fs::write(&config, provider).unwrap();
        for cli in ["chat", "serve"] {
            let state = dir.path().join(cli);
            let output = std::process::Command::new(env!("CARGO_BIN_EXE_aelia"))
                .env_clear()
                .args([cli, "--config"])
                .arg(&config)
                .arg("--state-dir")
                .arg(&state)
                .stdin(std::process::Stdio::null())
                .output()
                .unwrap();
            assert!(!output.status.success(), "{cli} accepted {provider}");
            assert!(String::from_utf8_lossy(&output.stderr).contains(expected));
            assert!(!state.exists(), "unverified boot opened state");
        }
    }
}

#[test]
fn chat_keeps_running_the_coordinator_with_idle_stdin() {
    use std::io::Write;
    let dir = support::private_temp();
    let state = dir.path().join("state");
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(&state, &entity).unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    store
        .propose_goal(
            "chat-expired",
            GoalSpec {
                initiator: "owner".into(),
                priority: 10,
                deadline_ms: Some(now),
                criterion_sequence: None,
                review_budget: 1,
            },
            now - 1,
        )
        .unwrap();
    let sequence = store.head().unwrap().sequence;
    drop(store);
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_aelia"))
        .env_clear()
        .arg("chat")
        .arg(&state)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let advanced = loop {
        if SqliteStore::inspect_existing(&state).is_ok_and(|(_, head)| head.sequence > sequence) {
            break true;
        }
        if Instant::now() >= deadline || child.try_wait().unwrap().is_some() {
            break false;
        }
        std::thread::sleep(Duration::from_millis(10));
    };
    if let Some(mut stdin) = child.stdin.take() {
        let _ = writeln!(stdin, "exit");
    }
    assert!(child.wait().unwrap().success());
    assert!(advanced, "chat did not tick until it saw input");
    assert_eq!(
        SqliteStore::open(&state, &entity)
            .unwrap()
            .goal("chat-expired")
            .unwrap()
            .unwrap()
            .state,
        GoalState::Failed
    );
}

#[cfg(unix)]
#[test]
fn chat_uses_private_status_and_task_cancellation_with_idle_stdin() {
    use aelia_domain::{TaskCommand, TaskOutcome, TaskState};
    use std::{
        io::Write,
        os::unix::fs::PermissionsExt,
        process::{Command, Stdio},
    };

    let dir = support::private_temp();
    let state = dir.path().join("state");
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(&state, &entity).unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let TaskOutcome::Admitted(task) = store
        .task_command(TaskCommand::Admit {
            decision: "private-pending-work".into(),
            deadline: now + 60_000,
            now,
        })
        .unwrap()
    else {
        panic!("expected a queued task")
    };
    drop(store);

    let socket = state.join("control.sock");
    let mut child = Command::new(env!("CARGO_BIN_EXE_aelia"))
        .env_clear()
        .arg("chat")
        .arg(&state)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let until = Instant::now() + Duration::from_secs(2);
    let socket_mode = loop {
        if let Ok(meta) = socket.symlink_metadata() {
            let mode = meta.permissions().mode() & 0o777;
            if mode == 0o600 {
                break Some(mode);
            }
        }
        if Instant::now() >= until || child.try_wait().unwrap().is_some() {
            break None;
        }
        std::thread::sleep(Duration::from_millis(4));
    };
    let run = |operation: &str, task: Option<&str>| {
        Command::new(env!("CARGO_BIN_EXE_aelia"))
            .env_clear()
            .args(["control", operation])
            .arg(&state)
            .args(task)
            .output()
            .unwrap()
    };
    let operations = socket_mode.map(|_| {
        let status = run("status", None);
        let stop = run("stop", None);
        let bogus = run("cancel", Some("0"));
        let unknown = run("cancel", Some("9223372036854775807"));
        let cancelled = run("cancel", Some(&task.0.to_string()));
        (status, stop, bogus, unknown, cancelled)
    });
    if let Some(mut stdin) = child.stdin.take() {
        let _ = writeln!(stdin, "exit");
    }
    let until = Instant::now() + Duration::from_secs(2);
    let exited = loop {
        if let Some(result) = child.try_wait().unwrap() {
            break result.success();
        }
        if Instant::now() >= until {
            let _ = child.kill();
            child.wait().unwrap();
            break false;
        }
        std::thread::sleep(Duration::from_millis(4));
    };
    let (status, stop, bogus, unknown, cancelled) =
        operations.expect("Chat did not bind a private control socket");
    assert!(exited);
    assert!(!socket.exists());
    assert!(status.status.success(), "{status:?}");
    assert!(!String::from_utf8_lossy(&status.stdout).contains("private-pending-work"));
    let metrics: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(metrics["local_admission"], true);
    assert_eq!(metrics["engine_active_task"], serde_json::Value::Null);
    assert!(!stop.status.success());
    assert!(!bogus.status.success());
    assert!(!unknown.status.success());
    assert!(cancelled.status.success(), "{cancelled:?}");
    assert_eq!(cancelled.stdout, b"cancelled\n");
    assert_eq!(
        SqliteStore::open(&state, &entity)
            .unwrap()
            .task_state(task)
            .unwrap(),
        Some(TaskState::Cancelled)
    );
}

#[cfg(unix)]
#[test]
fn private_owner_proposes_one_goal_review_to_running_chat() {
    use aelia_domain::{DecisionOutcome, DecisionReason};
    use std::{
        io::Write,
        os::unix::fs::PermissionsExt,
        process::{Command, Stdio},
    };

    let dir = support::private_temp();
    let state = dir.path().join("state");
    let entity = EntityId::new("aelia");
    let store = SqliteStore::open(&state, &entity).unwrap();
    let before = store.head().unwrap();
    drop(store);
    let mut child = Command::new(env!("CARGO_BIN_EXE_aelia"))
        .env_clear()
        .args(["chat", "--jsonl"])
        .arg(&state)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_aelia"))
            .env_clear()
            .args(["control", args[0]])
            .arg(&state)
            .args(&args[1..])
            .output()
            .unwrap()
    };
    let until = Instant::now() + Duration::from_secs(3);
    let outputs = loop {
        if state
            .join("control.sock")
            .symlink_metadata()
            .is_ok_and(|meta| meta.permissions().mode() & 0o777 == 0o600)
        {
            let input = child.stdin.as_mut().unwrap().write_all(
                b"{\"speaker\":\"owner\",\"addressed\":\"aelia\",\"text\":\"review-goal forged\"}\n",
            );
            let invalid = run(&["review-goal", "bad/goal"]);
            let proposed = run(&["review-goal", "juniper"]);
            let duplicate = run(&["review-goal", "juniper"]);
            let until = Instant::now() + Duration::from_secs(3);
            let metrics = loop {
                let status = run(&["status"]);
                let metrics: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
                if metrics["last_decision"]["reason"] == "PendingGoals" {
                    break Some(metrics);
                }
                if Instant::now() >= until || child.try_wait().unwrap().is_some() {
                    break None;
                }
                std::thread::sleep(Duration::from_millis(4));
            };
            break Some((input, invalid, proposed, duplicate, metrics));
        }
        if Instant::now() >= until || child.try_wait().unwrap().is_some() {
            break None;
        }
        std::thread::sleep(Duration::from_millis(4));
    };
    drop(child.stdin.take());
    let until = Instant::now() + Duration::from_secs(3);
    let exited = loop {
        if let Some(result) = child.try_wait().unwrap() {
            break result.success();
        }
        if Instant::now() >= until {
            let _ = child.kill();
            child.wait().unwrap();
            break false;
        }
        std::thread::sleep(Duration::from_millis(4));
    };
    let (input, invalid, proposed, duplicate, metrics) =
        outputs.expect("Chat did not bind a private control socket");
    input.unwrap();
    assert!(exited);
    assert!(!invalid.status.success());
    assert!(proposed.status.success(), "{proposed:?}");
    assert_eq!(proposed.stdout, b"proposed\n");
    assert!(!duplicate.status.success());
    let metrics = metrics.expect("goal was not reviewed with stdin still open");
    assert_eq!(metrics["last_decision"]["outcome"], "act");
    assert!(metrics["last_decision"]["event_sequence"].as_u64().unwrap() >= before.sequence + 3);
    assert_eq!(metrics["goal_review_due"], false);
    assert_eq!(metrics["cognition"]["scheduler"]["depth"], 1);
    assert!(!metrics.to_string().contains("forged"));

    let store = SqliteStore::open(&state, &entity).unwrap();
    assert!(store.goal("forged").unwrap().is_none());
    let goal = store.goal("juniper").unwrap().unwrap();
    assert_eq!(goal.state, GoalState::Proposed);
    assert_eq!(goal.revision, 1);
    let review = store.last_participation().unwrap().unwrap().decision;
    assert_eq!(review.outcome, DecisionOutcome::Act);
    assert_eq!(review.reason, DecisionReason::PendingGoals);
    assert_eq!(review.evidence_refs, ["goal:juniper"]);
    assert!(!review.needs_reasoning);
    assert!(review.grant_refs.is_empty());
    assert_eq!(store.next_goal_review(0).unwrap(), None);
    assert_eq!(store.task_usage(false).unwrap().queued, 0);
}

#[test]
fn chat_refuses_new_durable_work_under_disk_pressure_but_settles_deadlines() {
    use std::io::Write;

    let dir = support::private_temp();
    let state = dir.path().join("state");
    let config = dir.path().join("runtime.toml");
    std::fs::write(
        &config,
        "[storage]\nfree_bytes_min = 1125899906842624\nfree_bytes_resume = 2251799813685248\n",
    )
    .unwrap();
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(&state, &entity).unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    store
        .propose_goal(
            "settle-under-pressure",
            GoalSpec {
                initiator: "owner".into(),
                priority: 10,
                deadline_ms: Some(now),
                criterion_sequence: None,
                review_budget: 1,
            },
            now - 1,
        )
        .unwrap();
    let head = store.head().unwrap();
    drop(store);
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_aelia"))
        .env_clear()
        .args(["chat", "--config"])
        .arg(&config)
        .arg("--state-dir")
        .arg(&state)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let input = child.stdin.take().unwrap().write_all(b"hello\n");
    let deadline = Instant::now() + Duration::from_secs(3);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            break None;
        }
        std::thread::sleep(Duration::from_millis(4));
    };
    let output = child.wait_with_output().unwrap();
    assert!(status.is_some_and(|status| status.success()), "{output:?}");
    input.unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("Retryable"), "{stdout:?}");
    assert!(!stdout.contains("Hello."));
    let store = SqliteStore::open(&state, &entity).unwrap();
    assert!(store.last_participation().unwrap().is_none());
    assert_eq!(store.head().unwrap().state_revision, head.state_revision);
    assert_eq!(
        store.goal("settle-under-pressure").unwrap().unwrap().state,
        GoalState::Failed
    );
}

#[test]
fn serve_keeps_running_with_closed_stdin_and_expires_a_goal() {
    let dir = support::private_temp();
    let state = dir.path().join("state");
    let entity = EntityId::new("aelia");
    let mut store = SqliteStore::open(&state, &entity).unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    store
        .propose_goal(
            "expired",
            GoalSpec {
                initiator: "owner".into(),
                priority: 10,
                deadline_ms: Some(now),
                criterion_sequence: None,
                review_budget: 1,
            },
            now - 1,
        )
        .unwrap();
    store
        .commit(&aelia_domain::CanonicalCommand::Experience {
            key: "pending-ref-private".into(),
            source: "fixture".into(),
            text: "do not expose this retained content".into(),
            retention: aelia_domain::Retention::IndexEligible,
        })
        .unwrap();
    let sequence = store.head().unwrap().sequence;
    drop(store);
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_aelia"))
        .env_clear()
        .args(["serve", "--state-dir"])
        .arg(&state)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    #[cfg(unix)]
    let control_ready = || state.join("control.sock").exists();
    #[cfg(not(unix))]
    let control_ready = || true;
    let mut saw_progress = false;
    while Instant::now() < deadline {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        if control_ready()
            && SqliteStore::inspect_existing(&state).is_ok_and(|(_, head)| head.sequence > sequence)
        {
            saw_progress = true;
            break;
        }
        std::thread::yield_now();
    }
    #[cfg(unix)]
    let stopped = if saw_progress {
        let control = |operation: &str| {
            std::process::Command::new(env!("CARGO_BIN_EXE_aelia"))
                .env_clear()
                .args(["control", operation])
                .arg(&state)
                .output()
                .unwrap()
        };
        let paused = control("pause").status.success();
        let metrics = control("status");
        let resumed = control("resume").status.success();
        let stop = control("stop").status.success();
        let until = Instant::now() + Duration::from_secs(2);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status.success();
            }
            if Instant::now() >= until {
                break false;
            }
            std::thread::sleep(Duration::from_millis(4));
        };
        assert!(metrics.status.success(), "{metrics:?}");
        let metrics: serde_json::Value = serde_json::from_slice(&metrics.stdout).unwrap();
        assert_eq!(metrics["lifecycle"], "paused");
        assert_eq!(metrics["local_admission"], false);
        assert_eq!(metrics["reasoning_admission"], false);
        assert!(metrics["canonical"]["sequence"].as_u64().unwrap() > sequence);
        assert!(metrics["storage"]["records"].as_u64().unwrap() >= 2);
        assert!(metrics["storage"]["bytes"].as_u64().unwrap() > 0);
        assert!(metrics["storage"]["free_bytes"].as_u64().unwrap() > 0);
        assert_eq!(metrics["storage"]["throttled"], false);
        assert_eq!(metrics["memory"]["queued_retains"], 1);
        assert_eq!(metrics["memory"]["current_projections"], 0);
        assert!(metrics["memory"]["oldest_active_retain_age_ms"].is_u64());
        assert!(metrics["memory"]["latest_current_source_sequence"].is_null());
        for key in [
            "last_current_index_observation_age_ms",
            "last_current_retain_settlement_lag_ms",
        ] {
            assert_eq!(metrics["memory"].get(key), Some(&serde_json::Value::Null));
        }
        let payload = metrics.to_string();
        for private in [
            "expired",
            "pending-ref-private",
            "do not expose this retained content",
        ] {
            assert!(!payload.contains(private));
        }
        paused && resumed && stop && status
    } else {
        false
    };
    let _ = child.kill();
    let _ = child.wait();
    assert!(saw_progress);
    #[cfg(unix)]
    {
        assert!(
            stopped,
            "pause/resume/stop through the private control socket must succeed"
        );
        assert!(!state.join("control.sock").exists());
    }
    assert_eq!(
        SqliteStore::open(&state, &entity)
            .unwrap()
            .goal("expired")
            .unwrap()
            .unwrap()
            .state,
        GoalState::Failed
    );
}
