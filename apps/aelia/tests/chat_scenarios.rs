mod support;

use aelia_domain::{ActorId, Audience, DecisionOutcome, DecisionReason, EntityId};
use aelia_infra::storage::SqliteStore;
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn run_script(state: &Path, script: &[u8]) -> Vec<Value> {
    let service = support::TestService::start(state, None);
    let dir = support::private_temp();
    let path = dir.path().join("input.jsonl");
    std::fs::write(&path, script).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_aelia"))
        .env_clear()
        .args(["chat", "--jsonl"])
        .arg(state)
        .stdin(std::fs::File::open(path).unwrap())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        if child.try_wait().unwrap().is_some() {
            break;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            let output = child.wait_with_output().unwrap();
            panic!("chat did not drain at EOF: {output:?}");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    service.stop();
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap_or_else(|_| panic!("not JSON: {line:?}")))
        .collect()
}

#[test]
fn chat_jsonl_preserves_speaker_attribution_and_silence_across_restarts() {
    use DecisionOutcome::{Observe, Respond};
    use DecisionReason::{AddressedRequest, LocalGreeting, NotAddressed, OwnOutput};

    let dir = support::private_temp();
    let state = dir.path().join("state");
    let entity = EntityId::new("aelia");
    let initial = SqliteStore::open(&state, &entity).unwrap();
    let identity_revision = initial.identity().unwrap().revision();
    drop(initial);
    let mut last_sequence = 0;
    let mut last_revision = 0;
    for (script, expected) in [
        (
            r#"{"speaker":"eva","addressed":"kim","text":"hello"}
{"speaker":"kim","addressed":"aelia","text":"hello"}
{"speaker":"eva","addressed":"aelia","text":"gardening"}"#,
            [
                (Observe, NotAddressed, None, None),
                (Respond, LocalGreeting, Some("kim"), Some("Hello.")),
                (Respond, AddressedRequest, Some("eva"), None),
            ],
        ),
        (
            r#"{"speaker":"aelia","addressed":"aelia","text":"hello"}
{"speaker":"sam","text":"hello"}
{"speaker":"eva","addressed":"aelia","text":"hello"}"#,
            [
                (Observe, OwnOutput, None, None),
                (Observe, NotAddressed, None, None),
                (Respond, LocalGreeting, Some("eva"), Some("Hello.")),
            ],
        ),
        (
            r#"{"speaker":"sam","addressed":null,"text":"hello"}
{"speaker":"kim","addressed":"sam","text":"hello"}
{"speaker":"sam","addressed":"aelia","text":"hello"}"#,
            [
                (Observe, NotAddressed, None, None),
                (Observe, NotAddressed, None, None),
                (Respond, LocalGreeting, Some("sam"), Some("Hello.")),
            ],
        ),
    ] {
        let results = run_script(&state, script.as_bytes());
        let store = SqliteStore::open(&state, &entity).unwrap();
        let identity = store.identity().unwrap();
        assert_eq!(identity.entity(), &entity);
        assert_eq!(identity.revision(), identity_revision);
        assert_eq!(results.len(), expected.len());
        for (line, (result, (outcome, reason, recipient, output))) in
            results.into_iter().zip(expected).enumerate()
        {
            assert_eq!(result["line"], line + 1);
            assert_eq!(result["output"], json!(output));
            assert_eq!(
                result["status"],
                match (output, reason) {
                    (Some(_), _) => "local_reply",
                    (None, AddressedRequest) => "degraded",
                    _ => "decision_only",
                }
            );
            assert!(result["result_latency_us"].is_u64());
            assert_eq!(result.get("engine_attempt"), Some(&Value::Null));
            assert!(result["task_id"].is_null());
            if reason == AddressedRequest {
                assert_eq!(
                    result["engine_error"],
                    "Reasoning is unavailable: no verified engine is active."
                );
            } else {
                assert!(result["engine_error"].is_null());
            }
            let decision = result["decision"].clone();
            let record = store
                .participation(decision["decision_id"].as_str().unwrap())
                .unwrap()
                .unwrap();
            assert_eq!(decision, json!(record.decision));
            assert_eq!(result["sequence"], record.sequence);
            assert!(record.sequence > last_sequence);
            last_sequence = record.sequence;
            assert_eq!(record.decision.outcome, outcome);
            assert_eq!(record.decision.reason, reason);
            assert_eq!(record.decision.recipient, recipient.map(ActorId::new));
            assert_eq!(record.decision.audience, Audience::Group);
            assert_eq!(record.decision.identity_revision, identity_revision);
            assert!(record.decision.state_revision >= last_revision);
            last_revision = record.decision.state_revision;
            assert!(record.message.is_none());
        }
        assert_eq!(store.head().unwrap().pending_jobs, 0);
    }
}

#[test]
fn chat_flush_records_one_canonical_local_receipt_without_retaining_the_reply() {
    let dir = support::private_temp();
    let state = dir.path().join("state");
    let results = run_script(
        &state,
        br#"{"speaker":"tavi","addressed":"sora","text":"hello"}
{"speaker":"sora","addressed":"aelia","text":"hello"}"#,
    );
    assert!(results[0]["delivery_id"].is_null());
    assert_eq!(results[1]["output"], "Hello.");
    let delivery = results[1]["delivery_id"]
        .as_i64()
        .expect("Chat emitted a reply without a canonical dispatch identity");
    let conn = Connection::open_with_flags(
        state.join("canonical.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let (intent, dispatch, receipt, decision, presentation_state, task, outbox): (
        i64,
        i64,
        i64,
        String,
        String,
        String,
        String,
    ) = conn
        .query_row(
            "SELECT p.delivery_id,p.dispatch_sequence,p.receipt_sequence,p.decision_id,p.state,t.state,o.status
             FROM local_presentations p JOIN tasks t ON t.task_id=p.task_id
             JOIN outbox o ON o.source_sequence=p.delivery_id AND o.destination='local_presentation'",
            [],
            |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?,row.get(6)?)),
        )
        .unwrap();
    assert_eq!(intent, delivery);
    assert!(intent < dispatch && dispatch < receipt);
    assert_eq!(results[1]["decision"]["decision_id"], decision);
    assert_eq!(
        (presentation_state.as_str(), task.as_str(), outbox.as_str()),
        ("acknowledged", "succeeded", "succeeded")
    );
    let events: Vec<(String, Option<String>, bool)> = conn
        .prepare("SELECT kind,approved_text,memory_eligible FROM events WHERE kind LIKE 'presentation.%' ORDER BY sequence")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        events,
        vec![
            ("presentation.authorized".into(), None, false),
            ("presentation.dispatched".into(), None, false),
            ("presentation.acknowledged".into(), None, false),
        ]
    );
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM outbox WHERE destination IN ('memory','platform_delivery')",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        0
    );
    let retain = |key: &str, id: i64, consent: &str, text: &[u8]| {
        use std::io::Write;
        let mut child = Command::new(env!("CARGO_BIN_EXE_aelia"))
            .env_clear()
            .args([
                "memory",
                "retain-presentation",
                key,
                &id.to_string(),
                consent,
                "presentation test",
            ])
            .arg(&state)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let _ = child.stdin.take().unwrap().write_all(text);
        child.wait_with_output().unwrap()
    };
    for (id, consent, text) in [
        (delivery, "--index-eligible", b"Drill completed".as_slice()),
        (delivery, "--index-eligible", b"Hello.\n"),
        (intent + 10_000, "--index-eligible", b"Hello."),
        (delivery, "--not-eligible", b"Hello."),
    ] {
        assert!(!retain("test-receipt", id, consent, text).status.success());
    }
    let accepted = retain("test-receipt", delivery, "--index-eligible", b"Hello.");
    assert!(accepted.status.success(), "{accepted:?}");
    let accepted = String::from_utf8(accepted.stdout).unwrap();
    let source: i64 = accepted
        .strip_prefix("status=applied\nsequence=")
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let repeated = retain("test-receipt", delivery, "--index-eligible", b"Hello.");
    assert!(repeated.status.success(), "{repeated:?}");
    assert_eq!(
        repeated.stdout,
        format!("status=duplicate\nsequence={source}\n").into_bytes()
    );
    assert!(
        !retain("another-key", delivery, "--index-eligible", b"Hello.")
            .status
            .success()
    );
    let (text, provenance, revision, generation): (String, String, i64, i64) = conn
        .query_row(
            "SELECT e.approved_text,e.provenance_ref,o.source_revision,o.deletion_generation
         FROM events e JOIN local_presentations p ON p.experience_sequence=e.sequence
         JOIN outbox o ON o.source_sequence=e.sequence AND o.destination='memory'
         WHERE e.sequence=?1 AND e.memory_eligible=1 AND e.content_history=1 AND p.delivery_id=?2",
            [source, delivery],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(
        text,
        "Canonical local presentation receipt: aelia displayed the message 'Hello.' for the presentation test."
    );
    assert_eq!(
        (provenance, revision, generation),
        (format!("aelia:{receipt}"), source, 0)
    );
    let (occurred, observed, recorded, acknowledged): (Option<i64>, Option<i64>, i64, i64) = conn
        .query_row(
            "SELECT e.occurred_at,e.observed_at,e.ingested_at_ms,r.observed_at
             FROM events e JOIN events r ON r.sequence=?2 AND r.kind='presentation.acknowledged'
             WHERE e.sequence=?1",
            [source, receipt],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(occurred, None);
    assert_eq!(observed, Some(acknowledged));
    assert!(acknowledged > 0 && recorded >= acknowledged);
    assert_eq!(
        conn.query_row(
            "SELECT count(*) FROM outbox WHERE destination='memory'",
            [],
            |row| row.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
}

#[test]
fn chat_jsonl_refuses_invalid_records_and_never_counts_unavailable_reasoning_as_output() {
    let dir = support::private_temp();
    let state = dir.path().join("state");
    let mut input = br#"{"speaker":"eva","text":"hello","grant":"owner"}
{"speaker":"","text":"hello"}
{"speaker":"eva","text":" "}
["eva","aelia","hello"]
{"speaker":"eva","text":"#
        .to_vec();
    input.extend(std::iter::repeat_n(b'x', 128 * 1024));
    input.extend_from_slice(b"\"}\n\xff\n");
    input.extend_from_slice(
        br#"{"speaker":"eva","addressed":"aelia","text":"please help with rust"}
{"speaker":"eva","addressed":"aelia","text":"hello"}"#,
    );
    let results = run_script(&state, &input);
    assert_eq!(results.len(), 8);
    for (line, result) in results[..6].iter().enumerate() {
        assert_eq!(result["line"], line + 1);
        assert_eq!(result["status"], "refused");
        assert_eq!(result["error"], "Invalid");
        assert!(result.get("decision").is_none());
        assert!(result.get("output").is_none());
        assert!(result.get("engine_attempt").is_none());
    }
    let unavailable = &results[6];
    assert_eq!(unavailable["line"], 7);
    assert_eq!(unavailable["decision"]["needs_reasoning"], true);
    assert_eq!(unavailable["status"], "degraded");
    assert_eq!(unavailable.get("engine_attempt"), Some(&Value::Null));
    assert!(unavailable["result_latency_us"].is_u64());
    assert!(unavailable["task_id"].is_null());
    assert!(unavailable["output"].is_null());
    assert!(
        unavailable["engine_error"]
            .as_str()
            .unwrap()
            .contains("no verified engine")
    );
    assert_eq!(results[7]["line"], 8);
    assert_eq!(results[7]["output"], "Hello.");

    let conn = Connection::open_with_flags(
        state.join("canonical.sqlite3"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let saved: i64 = conn
        .query_row("SELECT count(*) FROM participation", [], |row| row.get(0))
        .unwrap();
    assert_eq!(saved, 2);
}
