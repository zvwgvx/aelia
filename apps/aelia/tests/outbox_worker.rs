#[path = "support/engine.rs"]
mod engine;
mod support;

use aelia_core::ports::memory::MemoryKernel;
use aelia_domain::{
    CanonicalCommand, CommitError, EntityId, MemoryBinding, MemoryOperationStatus,
    MemoryReadBudget, ProviderError, Retention,
};
use aelia_infra::storage::{MemoryJobResult, MemoryWorkKind, SqliteStore};
use aelia_infra::{
    memory::hindsight::{
        HindsightConfig,
        worker::{HindsightWorker, claim_memory_work, finish_memory_work},
    },
    transport::{DeleteTransportError, HttpTransport, ProviderTransport},
};
use serde_json::{Value, json};
use std::cell::RefCell;

#[derive(Default)]
struct PinnedApi {
    submit: RefCell<Option<Value>>,
    calls: RefCell<Vec<String>>,
    mission: RefCell<String>,
    alter_unit_lookup: Option<fn(&mut Value)>,
}

impl ProviderTransport for PinnedApi {
    fn post_json(&self, path: &str, body: &Value) -> Result<Value, String> {
        self.calls.borrow_mut().push(path.into());
        match path {
            "/v1/default/banks/bank/mental-models/persona/refresh" => {
                Ok(json!({"operation_id":"refresh-op","status":"pending"}))
            }
            "/v1/default/banks/bank/memories" => {
                assert!(
                    self.submit.replace(Some(body.clone())).is_none(),
                    "retain may not be sent twice"
                );
                Ok(
                    json!({"success":true,"bank_id":"bank","items_count":1,"async":true,"operation_id":body["operation_id"]}),
                )
            }
            "/v1/default/banks/bank/memories/recall" | "/v1/default/banks/bank/reflect" => {
                let submission = self.submit.borrow();
                let item = &submission.as_ref().unwrap()["items"][0];
                let fact = json!({"id":"fixture-unit","text":"provider projection","document_id":item["document_id"],"metadata":item["metadata"]});
                if path.ends_with("recall") {
                    Ok(json!({"results":[fact]}))
                } else {
                    Ok(json!({"text":"reflection proposal","based_on":{"memories":[fact]}}))
                }
            }
            "/v1/default/banks/bank/memories/get" => {
                assert_eq!(body, &json!({"ids":["fixture-unit"]}));
                let submission = self.submit.borrow();
                let item = &submission.as_ref().unwrap()["items"][0];
                let mut lookup = json!({"items":{"fixture-unit":{
                    "id":"fixture-unit","text":"provider projection","type":"experience",
                    "document_id":item["document_id"],"metadata":item["metadata"],
                    "tags":["bank"],"state":"valid"
                }},"missing":[]});
                if let Some(alter) = self.alter_unit_lookup {
                    alter(&mut lookup);
                }
                Ok(lookup)
            }
            _ => Err("unexpected request".into()),
        }
    }

    fn get_json(&self, path: &str) -> Result<Value, String> {
        self.calls.borrow_mut().push(path.into());
        if path == "/v1/default/banks/bank/config" {
            return Ok(
                json!({"bank_id":"bank","config":{"reflect_mission":self.mission.borrow().clone(),"disposition_empathy":3},"overrides":{}}),
            );
        }
        if path == "/v1/default/banks/bank/operations/refresh-op" {
            return Ok(json!({"operation_id":"refresh-op","status":"completed"}));
        }
        let submission = self.submit.borrow();
        let id = submission.as_ref().unwrap()["operation_id"]
            .as_str()
            .unwrap();
        if path == "/v1/default/banks/bank/mental-models/persona" {
            return Ok(json!({
                "id":"persona","bank_id":"bank","name":"fixture","is_stale":false,
                "tags":["bank"],"content":"reflection proposal\n",
                "reflect_response":{"text":"reflection proposal","based_on":{
                    "experience":[{"id":"fixture-unit","text":"provider projection","type":"experience"}]
                }}
            }));
        }
        assert_eq!(path, format!("/v1/default/banks/bank/operations/{id}"));
        Ok(json!({"operation_id":id,"status":"completed"}))
    }

    fn delete_json(&self, path: &str) -> Result<Value, DeleteTransportError> {
        self.calls.borrow_mut().push(path.into());
        let submission = self.submit.borrow();
        let document = submission.as_ref().unwrap()["items"][0]["document_id"]
            .as_str()
            .unwrap();
        assert_eq!(
            path,
            format!(
                "/v1/default/banks/bank/documents/{}",
                document.replace('#', "%23")
            )
        );
        Ok(
            json!({"success":true,"document_id":document,"message":"fixture","memory_units_deleted":1}),
        )
    }
}

fn worker() -> HindsightWorker<PinnedApi> {
    worker_with(PinnedApi::default())
}

fn worker_with(transport: PinnedApi) -> HindsightWorker<PinnedApi> {
    HindsightWorker::new(
        HindsightConfig::from_env(
            [
                ("AELIA_HINDSIGHT_ENABLED", Some("1".into())),
                ("AELIA_HINDSIGHT_BANK_ID", Some("bank".into())),
            ]
            .into_iter()
            .collect(),
        ),
        transport,
    )
}

fn source(dir: &tempfile::TempDir) -> (SqliteStore, u64, MemoryBinding) {
    let mut store = SqliteStore::open(dir.path(), &EntityId::new("fixture")).unwrap();
    let binding = MemoryBinding {
        bank: "bank".into(),
        conversation: None,
        revision: 1,
    };
    store.bind_memory(&binding).unwrap();
    let sequence = store
        .commit(&CanonicalCommand::Experience {
            key: "note".into(),
            source: "fixture".into(),
            text: "approved fixture".into(),
            retention: Retention::IndexEligible,
        })
        .unwrap()
        .sequence
        .unwrap();
    (store, sequence, binding)
}

#[test]
fn private_memory_diagnostics_distinguish_pending_fault_and_current_projection() {
    let dir = support::private_temp();
    let (mut store, old, binding) = source(&dir);
    let worker = worker();
    let inspect = |store: &SqliteStore| store.memory_diagnostics(i64::MAX as u64).unwrap();
    let queued = inspect(&store);
    assert_eq!(queued.queued_retains, 1);
    assert!(queued.oldest_active_retain_age_ms.is_some());
    assert_eq!(queued.current_projections, 0);
    assert_eq!(queued.latest_current_source_sequence, None);
    assert!(!queued.projections_quarantined);

    let submit = HindsightWorker::<PinnedApi>::claim(&mut store, &binding, 1, 1_000)
        .unwrap()
        .unwrap();
    assert_eq!(inspect(&store).leased_retains, 1);
    HindsightWorker::<PinnedApi>::finish(&mut store, worker.dispatch(submit), 2).unwrap();
    let poll = store
        .claim_memory_job(&binding, 502, 2_000)
        .unwrap()
        .unwrap();
    store
        .finish_memory_job(poll, MemoryJobResult::Retryable, 503)
        .unwrap();
    let failed = inspect(&store);
    assert_eq!(failed.queued_retains, 1);
    assert_eq!(failed.retrying_retains, 1);
    assert_eq!(failed.current_projections, 0);
    assert_eq!(
        store
            .memory_diagnostics(0)
            .unwrap()
            .oldest_active_retain_age_ms,
        None
    );

    drop(store);
    let mut store = SqliteStore::open(dir.path(), &EntityId::new("fixture")).unwrap();
    assert_eq!(inspect(&store), failed);
    let poll = HindsightWorker::<PinnedApi>::claim(&mut store, &binding, 2_503, 1_000)
        .unwrap()
        .unwrap();
    HindsightWorker::<PinnedApi>::finish(&mut store, worker.dispatch(poll), 2_504).unwrap();
    let indexed = inspect(&store);
    assert_eq!(indexed.queued_retains, 0);
    assert_eq!(indexed.retrying_retains, 0);
    assert_eq!(indexed.oldest_active_retain_age_ms, None);
    assert_eq!(indexed.current_projections, 1);
    assert_eq!(indexed.latest_current_source_sequence, Some(old));

    let corrected = store
        .commit(&CanonicalCommand::CorrectLocalExperience {
            key: "correct-diagnostics".into(),
            source_sequence: old,
            text: "replacement for diagnostics".into(),
        })
        .unwrap()
        .sequence
        .unwrap();
    let after = inspect(&store);
    assert_eq!(after.queued_retains, 1);
    assert_eq!(after.delete_backlog, 1);
    assert_eq!(after.current_projections, 0);
    assert_eq!(after.latest_current_source_sequence, None);
    let delete = store
        .claim_memory_job(&binding, 2_505, 1_000)
        .unwrap()
        .unwrap();
    assert_eq!(delete.kind(), MemoryWorkKind::Delete);
    store
        .finish_memory_job(delete, MemoryJobResult::Uncertain, 2_506)
        .unwrap();
    let blocked = inspect(&store);
    assert_eq!(blocked.delete_backlog, 1);
    assert_eq!(blocked.uncertain_jobs, 1);
    assert_eq!(blocked.current_projections, 0);
    assert!(store.read_retained(corrected).unwrap().is_some());
}

#[test]
fn exact_document_delete_retries_a_transient_response_after_reopen() {
    exercise_delete_retry("200 OK", |target| target, Some("DELETE"), true);
}

#[test]
fn exact_document_delete_reconciles_absence_without_resending_delete() {
    exercise_delete_retry(
        "404 Not Found",
        |_| json!({"detail":"Document not found"}),
        Some("stats"),
        true,
    );
    exercise_delete_retry(
        "404 Not Found",
        |_| json!({"detail":"Document not found"}),
        Some("stats"),
        false,
    );
}

#[test]
fn exact_document_delete_cannot_retry_a_generic_missing_foreign_or_wrong_revision_target() {
    exercise_delete_retry(
        "404 Not Found",
        |_| json!({"detail":"Not Found"}),
        None,
        false,
    );
    exercise_delete_retry("403 Forbidden", |_| json!({}), None, false);
    exercise_delete_retry(
        "200 OK",
        |mut target| {
            target["bank_id"] = json!("other");
            target
        },
        None,
        false,
    );
    exercise_delete_retry(
        "200 OK",
        |mut target| {
            target["document_metadata"]["deletion_generation"] = json!("1");
            target
        },
        None,
        false,
    );
}

fn exercise_delete_retry(
    read_status: &str,
    read_target: impl FnOnce(Value) -> Value,
    follow_up: Option<&str>,
    reconciles: bool,
) {
    use std::{
        io::{BufRead, BufReader, Write},
        net::TcpListener,
        time::Duration,
    };

    let dir = support::private_temp();
    let (mut store, old, binding) = source(&dir);
    let job = store.claim_memory_job(&binding, 1, 100).unwrap().unwrap();
    let provenance = job.provenance().clone();
    store
        .finish_memory_job(
            job,
            MemoryJobResult::Retain {
                operation_ref: "known-indexed".into(),
                status: MemoryOperationStatus::Completed,
            },
            2,
        )
        .unwrap();
    assert!(
        store
            .memory_evidence_current(&binding, &provenance)
            .unwrap()
    );
    store.suppress_source(old).unwrap();
    assert_eq!(store.read_retained(old), Ok(None));

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let transport = HttpTransport::with_deadline(
        format!("http://{}", listener.local_addr().unwrap()),
        "synthetic-key".into(),
        Duration::from_secs(2),
    )
    .unwrap();
    let worker = HindsightWorker::new(
        HindsightConfig::from_env(
            [
                ("AELIA_HINDSIGHT_ENABLED", Some("1".into())),
                ("AELIA_HINDSIGHT_BANK_ID", Some(binding.bank.clone())),
            ]
            .into_iter()
            .collect(),
        ),
        transport,
    );
    let document = aelia_infra::memory::hindsight::document_id_for(&provenance);
    let path = format!(
        "/v1/default/banks/bank/documents/{}",
        document.replace('#', "%23")
    );
    let target = json!({
        "id": document,
        "bank_id": binding.bank,
        "tags": [binding.bank],
        "document_metadata": {
            "source_id": provenance.source_id,
            "source_revision": provenance.source_revision.to_string(),
            "deletion_generation": provenance.deletion_generation.to_string(),
            "scope": provenance.scope,
        },
    });
    let exchange = |store: &mut SqliteStore, now, responses: &[(&str, &str, Value)]| {
        std::thread::scope(|scope| {
            let server = scope.spawn(|| {
                for (method, status, body) in responses {
                    let until = std::time::Instant::now() + Duration::from_secs(3);
                    let mut stream = loop {
                        match listener.accept() {
                            Ok((stream, _)) => break stream,
                            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                                assert!(std::time::Instant::now() < until, "{method} was not sent");
                                std::thread::sleep(Duration::from_millis(5));
                            }
                            Err(error) => panic!("accept {method}: {error}"),
                        }
                    };
                    stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                    let mut reader = BufReader::new(&mut stream);
                    let mut header = String::new();
                    reader.read_line(&mut header).unwrap();
                    let (method, path) = if *method == "stats" {
                        ("GET", "/v1/default/banks/bank/stats")
                    } else {
                        (*method, path.as_str())
                    };
                    assert_eq!(header, format!("{method} {path} HTTP/1.1\r\n"));
                    loop {
                        header.clear();
                        assert!(reader.read_line(&mut header).unwrap() > 0);
                        if header == "\r\n" {
                            break;
                        }
                    }
                    let body = body.to_string();
                    write!(
                        stream,
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .unwrap();
                }
            });
            let work = claim_memory_work(store, &binding, now, 100)
                .unwrap()
                .unwrap();
            finish_memory_work(store, worker.dispatch(work), now + 1).unwrap();
            server.join().unwrap();
        });
    };
    let raw = rusqlite::Connection::open_with_flags(
        dir.path().join("canonical.sqlite3"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let receipt = || -> (String, i64, Option<i64>, String) {
        raw.query_row(
            "SELECT o.status,o.attempt,o.next_retry_at,l.state FROM outbox o JOIN memory_projection_links l USING(source_sequence) WHERE o.source_sequence=?1 AND o.destination='memory_delete'",
            [old as i64],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap()
    };

    exchange(
        &mut store,
        10,
        &[("DELETE", "503 Service Unavailable", json!({}))],
    );
    assert_eq!(
        receipt(),
        (
            "retryable_failed".into(),
            1,
            Some(1_011),
            "provider_pending".into()
        )
    );
    assert!(
        !store
            .memory_evidence_current(&binding, &provenance)
            .unwrap()
    );
    let entity = store.entity().clone();
    drop(store);
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    assert!(
        store
            .claim_memory_job(&binding, 1_010, 100)
            .unwrap()
            .is_none()
    );
    let mut responses = vec![("GET", read_status, read_target(target))];
    match follow_up {
        Some("DELETE") => responses.push((
            "DELETE",
            "200 OK",
            json!({"success":true,"document_id":document}),
        )),
        Some("stats") if reconciles => responses.push((
            "stats",
            "200 OK",
            json!({"bank_id":"bank","total_documents":1}),
        )),
        Some("stats") => responses.push(("stats", "403 Forbidden", json!({}))),
        Some(other) => panic!("unexpected fixture method {other}"),
        None => {}
    }
    let (status, link) = if reconciles {
        ("succeeded", "provider_reconciled")
    } else {
        ("uncertain", "blocked")
    };
    exchange(&mut store, 1_011, &responses);
    assert_eq!(receipt(), (status.into(), 2, None, link.into()));
    assert!(
        store
            .claim_memory_job(&binding, 100_000, 100)
            .unwrap()
            .is_none()
    );
    assert!(
        matches!(listener.accept(), Err(error) if error.kind() == std::io::ErrorKind::WouldBlock)
    );
    assert_eq!(store.read_retained(old), Ok(None));
    assert!(
        !store
            .memory_evidence_current(&binding, &provenance)
            .unwrap()
    );
}

#[test]
fn expired_delete_leases_cannot_exceed_the_attempt_budget() {
    let dir = support::private_temp();
    let (mut store, old, binding) = source(&dir);
    let retain = store.claim_memory_job(&binding, 1, 10).unwrap().unwrap();
    let provenance = retain.provenance().clone();
    store
        .finish_memory_job(
            retain,
            MemoryJobResult::Retain {
                operation_ref: "op".into(),
                status: MemoryOperationStatus::Completed,
            },
            2,
        )
        .unwrap();
    store.suppress_source(old).unwrap();
    let mut now = 3;
    for _ in 0..7 {
        let claim = store.claim_memory_job(&binding, now, 10).unwrap().unwrap();
        assert_eq!(claim.kind(), MemoryWorkKind::Delete);
        assert_eq!(claim.provenance(), &provenance);
        now += 10;
        assert_eq!(
            store.finish_memory_job(claim, MemoryJobResult::Deleted, now),
            Err(CommitError::Busy)
        );
    }
    let last = store.claim_memory_job(&binding, now, 10).unwrap().unwrap();
    assert!(
        store
            .claim_memory_job(&binding, now + 9, 10)
            .unwrap()
            .is_none()
    );
    let entity = store.entity().clone();
    drop(store);
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    assert!(
        store
            .claim_memory_job(&binding, now + 10, 10)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.finish_memory_job(last, MemoryJobResult::Deleted, now + 10),
        Err(CommitError::Busy)
    );
    assert!(
        store
            .claim_memory_job(&binding, now + 10_000, 10)
            .unwrap()
            .is_none()
    );
    let diagnostics = store.memory_diagnostics(now + 10_000).unwrap();
    assert_eq!(
        (
            diagnostics.uncertain_jobs,
            diagnostics.delete_backlog,
            diagnostics.current_projections
        ),
        (1, 1, 0)
    );
    assert_eq!(store.read_retained(old), Ok(None));
}

#[test]
fn current_index_timing_persists_only_for_fenced_success_and_does_not_guess_legacy_clocks() {
    let dir = support::private_temp();
    let (mut store, old, binding) = source(&dir);
    let wall_ms = || {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    };
    let raw = rusqlite::Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    let enqueued: i64 = raw
        .query_row(
            "SELECT enqueued_at_ms FROM outbox WHERE source_sequence=?1 AND destination='memory'",
            [old as i64],
            |row| row.get(0),
        )
        .unwrap();
    let enqueued = u64::try_from(enqueued).unwrap();
    assert!(wall_ms().abs_diff(enqueued) < 30_000);
    let baseline = store.memory_diagnostics(enqueued + 50).unwrap();
    assert_eq!(baseline.last_current_index_observation_age_ms, None);
    assert_eq!(baseline.last_current_retain_settlement_lag_ms, None);
    let initial = store
        .claim_memory_job(&binding, enqueued + 10, 100)
        .unwrap()
        .unwrap();
    store
        .finish_memory_job(
            initial,
            MemoryJobResult::Retain {
                operation_ref: "op".into(),
                status: MemoryOperationStatus::Pending,
            },
            enqueued + 20,
        )
        .unwrap();
    let poll = store
        .claim_memory_job(&binding, enqueued + 520, 100)
        .unwrap()
        .unwrap();
    store
        .finish_memory_job(poll, MemoryJobResult::Retryable, enqueued + 530)
        .unwrap();
    let poll = store
        .claim_memory_job(&binding, enqueued + 2_530, 100)
        .unwrap()
        .unwrap();
    assert_eq!(
        store
            .memory_diagnostics(enqueued + 2_531)
            .unwrap()
            .last_current_index_observation_age_ms,
        None
    );
    let current = MemoryJobResult::Retain {
        operation_ref: "op".into(),
        status: MemoryOperationStatus::Completed,
    };
    assert_eq!(
        store.finish_memory_job(poll, current.clone(), enqueued + 2_630),
        Err(CommitError::Busy)
    );
    assert_eq!(
        store
            .memory_diagnostics(enqueued + 2_630)
            .unwrap()
            .current_projections,
        0
    );
    let recovered = store
        .claim_memory_job(&binding, enqueued + 2_630, 100)
        .unwrap()
        .unwrap();
    store
        .finish_memory_job(recovered, current, enqueued + 2_650)
        .unwrap();
    let status_at = enqueued + 2_720;
    let metrics = store.memory_diagnostics(status_at).unwrap();
    assert_eq!(metrics.last_current_index_observation_age_ms, Some(70));
    assert_eq!(metrics.last_current_retain_settlement_lag_ms, Some(2_650));
    assert_eq!(
        store
            .memory_diagnostics(enqueued)
            .unwrap()
            .last_current_index_observation_age_ms,
        None
    );
    drop(store);
    let mut store = SqliteStore::open(dir.path(), &EntityId::new("fixture")).unwrap();
    assert_eq!(store.memory_diagnostics(status_at).unwrap(), metrics);

    store.suppress_source(old).unwrap();
    let suppressed = store.memory_diagnostics(status_at).unwrap();
    assert_eq!(suppressed.last_current_index_observation_age_ms, None);
    assert_eq!(suppressed.last_current_retain_settlement_lag_ms, None);
    let delete = store
        .claim_memory_job(&binding, status_at, 100)
        .unwrap()
        .unwrap();
    store
        .finish_memory_job(delete, MemoryJobResult::Deleted, status_at + 1)
        .unwrap();
    let next = store
        .commit(&CanonicalCommand::Experience {
            key: "legacy-clockless".into(),
            source: "fixture".into(),
            text: "legacy eligible report".into(),
            retention: Retention::IndexEligible,
        })
        .unwrap()
        .sequence
        .unwrap();
    raw.execute(
        "UPDATE outbox SET enqueued_at_ms=NULL WHERE source_sequence=?1 AND destination='memory'",
        [next as i64],
    )
    .unwrap();
    let retain = store
        .claim_memory_job(&binding, status_at + 2, 100)
        .unwrap()
        .unwrap();
    store
        .finish_memory_job(
            retain,
            MemoryJobResult::Retain {
                operation_ref: "clockless-op".into(),
                status: MemoryOperationStatus::Completed,
            },
            status_at + 3,
        )
        .unwrap();
    let legacy = store.memory_diagnostics(status_at + 10).unwrap();
    assert_eq!(legacy.current_projections, 1);
    assert_eq!(legacy.last_current_index_observation_age_ms, Some(7));
    assert_eq!(legacy.last_current_retain_settlement_lag_ms, None);
    let binding = store
        .adopt_memory_policy(&binding, &"1".repeat(64))
        .unwrap();
    assert_eq!(binding.revision, 2);
    let changed = store.memory_diagnostics(status_at + 10).unwrap();
    assert_eq!(changed.current_projections, 0);
    assert_eq!(changed.last_current_index_observation_age_ms, None);
}

#[test]
fn a_changed_bank_policy_fences_pending_refresh_and_quarantines_old_projection() {
    use aelia_infra::storage::ModelRefreshState;
    let dir = support::private_temp();
    let (mut store, _, binding) = source(&dir);
    let transport = PinnedApi::default();
    let config = HindsightConfig::from_env(
        [
            ("AELIA_HINDSIGHT_ENABLED", Some("1".into())),
            ("AELIA_HINDSIGHT_BANK_ID", Some("bank".into())),
        ]
        .into_iter()
        .collect(),
    );
    let first = config.bank_policy_fingerprint(&transport, "bank").unwrap();
    let binding = store.adopt_memory_policy(&binding, &first).unwrap();
    let provider = HindsightWorker::new(config.clone(), transport);
    for now in [1, 502] {
        let job = HindsightWorker::<PinnedApi>::claim(&mut store, &binding, now, 1000)
            .unwrap()
            .unwrap();
        HindsightWorker::<PinnedApi>::finish(&mut store, provider.dispatch(job), now + 1).unwrap();
    }
    let evidence = provider
        .kernel(&store)
        .recall(
            &binding,
            "fact",
            MemoryReadBudget {
                max_items: 4,
                max_bytes: 4096,
                ..MemoryReadBudget::RECALL
            },
        )
        .unwrap()
        .remove(0);
    let operation = provider
        .begin_model_refresh(&mut store, &binding, "persona", 600, || 601)
        .unwrap();
    assert_eq!(operation, "refresh-op");
    assert!(matches!(
        provider.begin_model_refresh(&mut store, &binding, "persona", 602, || 602),
        Err(ProviderError::OperationFailed(_))
    ));
    drop(store);
    let mut store = SqliteStore::open(dir.path(), &EntityId::new("fixture")).unwrap();
    assert_eq!(
        store
            .model_refresh_operation(&binding, "persona")
            .unwrap()
            .as_deref(),
        Some("refresh-op")
    );
    let changed = PinnedApi {
        mission: RefCell::new("changed fixture policy".into()),
        ..PinnedApi::default()
    };
    let revision = config.bank_policy_fingerprint(&changed, "bank").unwrap();
    assert_ne!(revision, first);
    let next = store.adopt_memory_policy(&binding, &revision).unwrap();
    assert_eq!(next.revision, binding.revision + 1);
    assert_eq!(
        provider
            .poll_model_refresh(&mut store, &next, "persona", 603)
            .unwrap(),
        ModelRefreshState::Stale
    );
    assert_eq!(
        store.memory_evidence_current(&next, &evidence.provenance),
        Ok(false)
    );
    assert!(matches!(
        provider.kernel(&store).read_mental_model(
            &next,
            "persona",
            MemoryReadBudget {
                max_items: 4,
                max_bytes: 4096,
                ..MemoryReadBudget::RECALL
            }
        ),
        Err(ProviderError::Unavailable)
    ));
}

#[test]
fn durable_retain_poll_recall_and_reflect_require_current_canonical_lineage() {
    let dir = support::private_temp();
    let (mut store, sequence, binding) = source(&dir);
    let worker = worker();
    let job = HindsightWorker::<PinnedApi>::claim(&mut store, &binding, 1, 1_000)
        .unwrap()
        .unwrap();
    HindsightWorker::<PinnedApi>::finish(&mut store, worker.dispatch(job), 2).unwrap();
    let budget = MemoryReadBudget {
        max_items: 4,
        max_bytes: 4096,
        ..MemoryReadBudget::RECALL
    };
    assert!(
        worker
            .kernel(&store)
            .recall(&binding, "fact", budget)
            .unwrap()
            .is_empty()
    );
    drop(store);
    let mut store = SqliteStore::open(dir.path(), &EntityId::new("fixture")).unwrap();
    let job = HindsightWorker::<PinnedApi>::claim(&mut store, &binding, 502, 1_000)
        .unwrap()
        .unwrap();
    HindsightWorker::<PinnedApi>::finish(&mut store, worker.dispatch(job), 503).unwrap();
    let evidence = worker
        .kernel(&store)
        .recall(&binding, "fact", budget)
        .unwrap();
    assert_eq!(evidence.len(), 1);
    assert_eq!(evidence[0].text, "provider projection");
    let reflection = worker
        .kernel(&store)
        .reflect(&binding, "fact", budget)
        .unwrap();
    assert_eq!(reflection.evidence, vec![evidence[0].provenance.clone()]);
    let model = worker
        .kernel(&store)
        .read_mental_model(&binding, "persona", budget)
        .unwrap();
    assert_eq!(model.evidence, reflection.evidence);
    assert!(store.adopted_belief(&binding, "belief").unwrap().is_none());
    let belief = store
        .adopt_reflection(aelia_infra::storage::BeliefAdoption {
            binding: &binding,
            id: "belief",
            expected_revision: 0,
            expected_state: 0,
            expected_identity: 1,
            attempt: None,
            now_ms: 503,
            proposal: reflection,
            max_bytes: 4096,
        })
        .unwrap();
    assert_eq!(belief.revision, 1);
    assert_eq!(store.head().unwrap().state_revision, 1);
    assert_eq!(store.state_snapshot().unwrap().state().revision, 1);
    let before = store.head().unwrap();
    let stale = worker
        .kernel(&store)
        .reflect(&binding, "fact", budget)
        .unwrap();
    assert!(matches!(
        store.adopt_reflection(aelia_infra::storage::BeliefAdoption {
            binding: &binding,
            id: "belief",
            expected_revision: 1,
            expected_state: 0,
            expected_identity: 1,
            attempt: None,
            now_ms: 503,
            proposal: stale,
            max_bytes: 4096,
        }),
        Err(CommitError::Busy)
    ));
    assert_eq!(store.head().unwrap(), before);
    assert_eq!(
        store
            .adopted_belief(&binding, "belief")
            .unwrap()
            .unwrap()
            .claim,
        "reflection proposal"
    );
    let mut wrong = binding.clone();
    wrong.bank = "not-bound".into();
    assert_eq!(
        worker.kernel(&store).recall(&wrong, "fact", budget),
        Err(ProviderError::ScopeDenied)
    );
    store.suppress_source(sequence).unwrap();
    assert_eq!(store.head().unwrap().state_revision, 2);
    assert_eq!(store.state_snapshot().unwrap().state().revision, 2);
    assert!(store.adopted_belief(&binding, "belief").unwrap().is_none());
    assert!(matches!(
        worker
            .kernel(&store)
            .read_mental_model(&binding, "persona", budget),
        Err(ProviderError::ProvenanceMissing)
    ));
    assert!(
        worker
            .kernel(&store)
            .recall(&binding, "fact", budget)
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        worker.kernel(&store).reflect(&binding, "fact", budget),
        Err(ProviderError::ProvenanceMissing)
    ));
    let job = HindsightWorker::<PinnedApi>::claim(&mut store, &binding, 504, 1_000)
        .unwrap()
        .unwrap();
    HindsightWorker::<PinnedApi>::finish(&mut store, worker.dispatch(job), 505).unwrap();
    let conn = rusqlite::Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    let state: String = conn
        .query_row("SELECT state FROM memory_projection_links", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(state, "provider_reconciled");
    assert!(
        worker
            .kernel(&store)
            .recall(&binding, "fact", budget)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn mental_model_fails_closed_when_a_cited_unit_does_not_resolve_exactly() {
    type AlterLookup = fn(&mut Value);
    let cases: [(&str, AlterLookup); 5] = [
        ("missing", |lookup| {
            *lookup = json!({"items":{},"missing":["fixture-unit"]});
        }),
        ("changed", |lookup| {
            lookup["items"]["fixture-unit"]["text"] = json!("revised projection");
        }),
        ("invalidated", |lookup| {
            lookup["items"]["fixture-unit"]["state"] = json!("invalidated");
        }),
        ("foreign tags", |lookup| {
            lookup["items"]["fixture-unit"]["tags"] = json!(["bank", "foreign"]);
        }),
        ("wrong document", |lookup| {
            lookup["items"]["fixture-unit"]["document_id"] = json!("another@1#0");
        }),
    ];
    for (case, alter) in cases {
        let dir = support::private_temp();
        let (mut store, _, binding) = source(&dir);
        let worker = worker_with(PinnedApi {
            alter_unit_lookup: Some(alter),
            ..PinnedApi::default()
        });
        for now in [1, 502] {
            let work = HindsightWorker::<PinnedApi>::claim(&mut store, &binding, now, 1_000)
                .unwrap()
                .unwrap();
            HindsightWorker::<PinnedApi>::finish(&mut store, worker.dispatch(work), now + 1)
                .unwrap();
        }
        assert_eq!(
            worker
                .kernel(&store)
                .read_mental_model(&binding, "persona", MemoryReadBudget::RECALL)
                .err(),
            Some(ProviderError::ProvenanceMissing),
            "{case}"
        );
    }
}

#[test]
fn paused_coordinator_finishes_inflight_memory_without_starting_the_next_job() {
    use aelia::runtime::controller::{Controller, ControllerConfig, DisabledEngine};
    use aelia::runtime::perception::PerceptionGateway;
    use aelia_infra::memory::hindsight::worker::{MemoryCompletion, MemoryDispatch, MemoryWork};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};
    struct HeldRetain(
        HindsightWorker<PinnedApi>,
        mpsc::SyncSender<()>,
        mpsc::Receiver<()>,
    );
    impl MemoryDispatch for HeldRetain {
        fn dispatch_job(&self, work: MemoryWork) -> MemoryCompletion {
            self.1.try_send(()).unwrap();
            self.2.recv_timeout(Duration::from_secs(3)).unwrap();
            self.0.dispatch(work)
        }
    }
    let dir = support::private_temp();
    let (mut store, source, binding) = source(&dir);
    let second = store
        .commit(&CanonicalCommand::Experience {
            key: "second".into(),
            source: "fixture".into(),
            text: "queued".into(),
            retention: Retention::IndexEligible,
        })
        .unwrap()
        .sequence
        .unwrap();
    let entity = store.entity().clone();
    let controller =
        Controller::boot(ControllerConfig::new(entity, 1_000), store, DisabledEngine).unwrap();
    let mut gateway = PerceptionGateway::new(controller);
    let (started, received) = mpsc::sync_channel(1);
    let (release, held) = mpsc::sync_channel(1);
    gateway
        .register_memory_worker(binding, HeldRetain(worker(), started, held))
        .unwrap();
    let (control, runner) = gateway.start(|| 100, |_, _| {}).unwrap();
    received.recv_timeout(Duration::from_secs(2)).unwrap();
    control
        .pause()
        .unwrap()
        .recv_timeout(Duration::from_millis(500))
        .unwrap()
        .unwrap();
    release.send(()).unwrap();
    let conn = rusqlite::Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    let until = Instant::now() + Duration::from_secs(2);
    loop {
        let operation: Option<String> = conn.query_row("SELECT operation_ref FROM outbox WHERE source_sequence=?1 AND destination='memory'",[source as i64],|r|r.get(0)).unwrap();
        if operation.is_some() {
            break;
        }
        assert!(
            Instant::now() < until,
            "settlement did not commit while paused"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
    let attempt: i64 = conn
        .query_row(
            "SELECT attempt FROM outbox WHERE source_sequence=?1 AND destination='memory'",
            [second as i64],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(attempt, 0);
    control
        .drain(Instant::now() + Duration::from_millis(200))
        .unwrap();
    let report = runner.join().unwrap();
    assert_eq!(
        (
            report.memory_settled,
            report.memory_errors,
            report.memory_inflight
        ),
        (1, 0, false)
    );
}

#[test]
fn coordinator_processes_two_exact_scoped_banks_and_reconciles_only_the_corrected_source() {
    use aelia::runtime::controller::{Controller, ControllerConfig, DisabledEngine};
    use aelia::runtime::perception::PerceptionGateway;
    use aelia_domain::{ActorId, Audience, ConversationScope};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    #[derive(Clone)]
    struct ScopedApi {
        bank: &'static str,
        calls: Arc<Mutex<Vec<(String, String)>>>,
    }
    impl ProviderTransport for ScopedApi {
        fn post_json(&self, path: &str, body: &Value) -> Result<Value, String> {
            assert_eq!(path, format!("/v1/default/banks/{}/memories", self.bank));
            let item = &body["items"][0];
            assert_eq!(item["metadata"]["scope"], self.bank);
            assert_eq!(item["tags"], json!([self.bank]));
            let text = item["content"].as_str().unwrap();
            self.calls
                .lock()
                .unwrap()
                .push((self.bank.into(), text.into()));
            Ok(json!({"success":true,"operation_id":body["operation_id"],"status":"completed"}))
        }

        fn delete_json(&self, path: &str) -> Result<Value, DeleteTransportError> {
            let prefix = format!("/v1/default/banks/{}/documents/", self.bank);
            let id = path.strip_prefix(&prefix).unwrap().replace("%23", "#");
            self.calls
                .lock()
                .unwrap()
                .push((self.bank.into(), format!("delete {id}")));
            Ok(json!({"success":true,"document_id":id,"memory_units_deleted":1}))
        }
    }

    let dir = support::private_temp();
    let entity = EntityId::new("aelia");
    let direct =
        ConversationScope::local_chat("shared-label", &Audience::Participant(ActorId::new("fern")))
            .unwrap();
    let group = ConversationScope::local_chat("shared-label", &Audience::Group).unwrap();
    let bind = |bank: &str, scope| MemoryBinding {
        bank: bank.into(),
        revision: 1,
        conversation: Some(scope),
    };
    let direct_bank = bind("direct-bank", direct.clone());
    let group_bank = bind("group-bank", group.clone());
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    for binding in [&direct_bank, &group_bank] {
        store.bind_memory(binding).unwrap();
        assert_eq!(
            store
                .memory_binding_for_bank(&binding.bank)
                .unwrap()
                .as_ref(),
            Some(binding)
        );
        assert_eq!(
            store
                .memory_binding_for_scope(binding.conversation.as_ref())
                .unwrap()
                .as_ref(),
            Some(binding)
        );
    }
    assert!(
        store
            .bind_memory(&bind("direct-bank", group.clone()))
            .is_err()
    );
    let retain = |key: &str, binding: &MemoryBinding, speaker: &str, text: &str| {
        CanonicalCommand::RetainScopedReport {
            key: key.into(),
            binding: binding.clone(),
            speaker: ActorId::new(speaker),
            text: text.into(),
        }
    };
    assert_eq!(
        store.commit(&retain(
            "bad-peer",
            &direct_bank,
            "reed",
            "not Fern's report"
        )),
        Err(CommitError::InvalidInput)
    );
    let private = store
        .commit(&retain(
            "private",
            &direct_bank,
            "fern",
            "synthetic private preference",
        ))
        .unwrap()
        .sequence
        .unwrap();
    let shared = store
        .commit(&retain(
            "group",
            &group_bank,
            "reed",
            "synthetic group report",
        ))
        .unwrap()
        .sequence
        .unwrap();
    assert_eq!(store.read_retained(private).unwrap(), None);
    assert_eq!(store.read_scoped_retained(private, &group).unwrap(), None);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let dispatch = |store, expected| {
        let controller = Controller::boot(
            ControllerConfig::new(entity.clone(), 1_000),
            store,
            DisabledEngine,
        )
        .unwrap();
        let mut gateway = PerceptionGateway::new(controller);
        for (binding, bank) in [(&direct_bank, "direct-bank"), (&group_bank, "group-bank")] {
            let worker = || {
                HindsightWorker::new(
                    HindsightConfig::from_route(
                        "http://127.0.0.1:1",
                        Some(bank.into()),
                        aelia_domain::SecretRef::Env("TEST_KEY".into()),
                    )
                    .unwrap(),
                    ScopedApi {
                        bank,
                        calls: calls.clone(),
                    },
                )
            };
            gateway
                .register_memory_worker(binding.clone(), worker())
                .unwrap();
            assert!(
                gateway
                    .register_memory_worker(binding.clone(), worker())
                    .is_err()
            );
        }
        let (control, runner) = gateway.start(|| 100, |_, _| {}).unwrap();
        let until = Instant::now() + Duration::from_secs(2);
        loop {
            let status = control
                .status()
                .unwrap()
                .recv_timeout(Duration::from_millis(500))
                .unwrap();
            assert_eq!(status.memory_errors, 0);
            if status.memory_settled == expected {
                break;
            }
            assert!(Instant::now() < until);
        }
        control
            .drain(Instant::now() + Duration::from_millis(200))
            .unwrap();
        let report = runner.join().unwrap();
        assert_eq!(report.memory_settled, expected);
        assert_eq!(report.memory_errors, 0);
        assert!(!report.memory_inflight);
        SqliteStore::open(dir.path(), &entity).unwrap()
    };
    store = dispatch(store, 2);
    assert_eq!(
        *calls.lock().unwrap(),
        [
            (
                "direct-bank".into(),
                "fern reported: synthetic private preference".into()
            ),
            (
                "group-bank".into(),
                "reed reported: synthetic group report".into()
            ),
        ]
    );
    let correction = |binding: &MemoryBinding| CanonicalCommand::CorrectScopedExperience {
        key: "correction".into(),
        binding: binding.clone(),
        source_sequence: private,
        text: "Fern withdrew the synthetic private preference.".into(),
    };
    let before = store.head().unwrap();
    assert_eq!(
        store.commit(&correction(&group_bank)),
        Err(CommitError::InvalidInput)
    );
    assert_eq!(store.head().unwrap(), before);
    let replacement = store
        .commit(&correction(&direct_bank))
        .unwrap()
        .sequence
        .unwrap();
    assert_eq!(store.read_scoped_retained(private, &direct).unwrap(), None);
    store = dispatch(store, 2);
    assert_eq!(
        calls.lock().unwrap()[2..],
        [
            (
                "direct-bank".into(),
                format!("delete aelia:{private}@{private}#0")
            ),
            (
                "direct-bank".into(),
                "Operator correction: Fern withdrew the synthetic private preference.".into()
            ),
        ]
    );
    let provenance = |binding: &MemoryBinding, seq| aelia_domain::Provenance {
        source_id: format!("aelia:{seq}"),
        source_revision: seq,
        deletion_generation: 0,
        scope: binding.bank.clone(),
    };
    assert!(
        !store
            .memory_evidence_current(&direct_bank, &provenance(&direct_bank, private))
            .unwrap()
    );
    assert!(
        store
            .memory_evidence_current(&direct_bank, &provenance(&direct_bank, replacement))
            .unwrap()
    );
    assert!(
        store
            .memory_evidence_current(&group_bank, &provenance(&group_bank, shared))
            .unwrap()
    );
    assert!(
        !store
            .memory_evidence_current(&group_bank, &provenance(&group_bank, replacement))
            .unwrap()
    );
}

#[test]
fn portable_memory_preserves_adopted_revision_and_applies_the_current_tombstone_ledger() {
    let dir = support::private_temp();
    let (mut authority, sequence, binding) = source(&dir);
    authority
        .commit(&CanonicalCommand::Experience {
            key: "transient".into(),
            source: "fixture".into(),
            text: "should-not-leave-ram".into(),
            retention: Retention::Transient,
        })
        .unwrap();
    let worker = worker();
    for now in [1, 502] {
        let job = HindsightWorker::<PinnedApi>::claim(&mut authority, &binding, now, 1_000)
            .unwrap()
            .unwrap();
        HindsightWorker::<PinnedApi>::finish(&mut authority, worker.dispatch(job), now + 1)
            .unwrap();
    }
    let budget = MemoryReadBudget {
        max_items: 4,
        max_bytes: 4096,
        ..MemoryReadBudget::RECALL
    };
    for revision in 0..2 {
        let proposal = worker
            .kernel(&authority)
            .reflect(&binding, "fixture", budget)
            .unwrap();
        authority
            .adopt_reflection(aelia_infra::storage::BeliefAdoption {
                binding: &binding,
                id: "portable-belief",
                expected_revision: revision,
                expected_state: revision,
                expected_identity: 1,
                attempt: None,
                now_ms: 600,
                proposal,
                max_bytes: 4096,
            })
            .unwrap();
    }
    let original = authority
        .adopted_belief(&binding, "portable-belief")
        .unwrap()
        .unwrap();
    let bytes = authority
        .export_memory(&binding)
        .unwrap()
        .to_json()
        .unwrap();
    assert!(!String::from_utf8_lossy(&bytes).contains("should-not-leave-ram"));
    let package = aelia_infra::storage::ExportPackage::from_json(&bytes).unwrap();
    let mut target = SqliteStore::in_memory(authority.entity()).unwrap();
    target.bind_memory(&binding).unwrap();
    let report = target.import_memory(&package, &authority).unwrap();
    assert_eq!(
        (report.experiences, report.beliefs, report.duplicates),
        (1, 1, 0)
    );
    assert_eq!(target.head().unwrap().state_revision, 1);
    assert_eq!(target.state_snapshot().unwrap().state().revision, 1);
    let imported = target
        .adopted_belief(&binding, "portable-belief")
        .unwrap()
        .unwrap();
    assert_eq!(
        (imported.revision, imported.claim, imported.evidence),
        (original.revision, original.claim, original.evidence)
    );
    assert_eq!(
        target
            .import_memory(&package, &authority)
            .unwrap()
            .duplicates,
        2
    );
    let mut tampered = serde_json::from_slice::<Value>(&bytes).unwrap();
    tampered["sources"][0][3] = json!("changed content");
    let tampered =
        aelia_infra::storage::ExportPackage::from_json(&serde_json::to_vec(&tampered).unwrap())
            .unwrap();
    assert_eq!(
        target.import_memory(&tampered, &authority),
        Err(CommitError::IdempotencyConflict)
    );
    authority.suppress_source(sequence).unwrap();
    assert_eq!(
        target
            .import_memory(&package, &authority)
            .unwrap()
            .suppressed,
        2
    );
    assert_eq!(target.read_retained(1).unwrap(), None);
    assert!(
        target
            .adopted_belief(&binding, "portable-belief")
            .unwrap()
            .is_none()
    );
    let mut clean = SqliteStore::in_memory(authority.entity()).unwrap();
    clean.bind_memory(&binding).unwrap();
    assert_eq!(
        clean
            .import_memory(&package, &authority)
            .unwrap()
            .suppressed,
        2
    );
    assert_eq!(clean.head().unwrap().sequence, 0);
    assert!(matches!(
        aelia_infra::storage::ExportPackage::from_json(b"[]"),
        Err(CommitError::InvalidInput)
    ));
}

#[test]
fn rejected_reimport_still_applies_current_deletions_to_existing_copies() {
    let dir = support::private_temp();
    let authority_dir = dir.path().join("authority");
    let target_dir = dir.path().join("target");
    let entity = EntityId::new("fixture");
    let binding = MemoryBinding {
        bank: "bank".into(),
        conversation: None,
        revision: 1,
    };
    let mut authority = SqliteStore::open(&authority_dir, &entity).unwrap();
    authority.bind_memory(&binding).unwrap();
    for key in ["removed", "unchanged"] {
        authority
            .commit(&CanonicalCommand::Experience {
                key: key.into(),
                source: "fixture".into(),
                text: format!("approved {key}"),
                retention: Retention::IndexEligible,
            })
            .unwrap();
    }
    let original = authority.export_memory(&binding).unwrap();
    let mut target = SqliteStore::open(&target_dir, &entity).unwrap();
    target.bind_memory(&binding).unwrap();
    assert_eq!(
        target
            .import_memory(&original, &authority)
            .unwrap()
            .experiences,
        2
    );
    assert_eq!(
        target.read_retained(1).unwrap().as_deref(),
        Some("approved removed")
    );
    authority
        .commit(&CanonicalCommand::CorrectLocalExperience {
            key: "new".into(),
            source_sequence: 1,
            text: "approved new".into(),
        })
        .unwrap();
    let bytes = authority
        .export_memory(&binding)
        .unwrap()
        .to_json()
        .unwrap();
    let mut invalid: Value = serde_json::from_slice(&bytes).unwrap();
    invalid["sources"].as_array_mut().unwrap().reverse();
    invalid["sources"][1][3] = json!("tampered unchanged");
    let invalid =
        aelia_infra::storage::ExportPackage::from_json(&serde_json::to_vec(&invalid).unwrap())
            .unwrap();
    let before = target.head().unwrap();
    assert_eq!(
        target.import_memory(&invalid, &authority),
        Err(CommitError::IdempotencyConflict)
    );
    drop(target);
    let target = SqliteStore::open(&target_dir, &entity).unwrap();
    assert_eq!(target.read_retained(1).unwrap(), None);
    assert!(target.suppression_generation(1).unwrap() > 0);
    assert_eq!(
        target.read_retained(2).unwrap().as_deref(),
        Some("approved unchanged")
    );
    let after = target.head().unwrap();
    assert_eq!(after.sequence, before.sequence + 1);
    assert_eq!(after.pending_jobs, before.pending_jobs - 1);
}

#[test]
fn pressured_import_commits_deletions_without_admitting_new_content() {
    use aelia_domain::StorageConfig;

    let source_dir = support::private_temp();
    let (mut authority, first, binding) = source(&source_dir);
    let entity = authority.entity().clone();
    let receiver_dir = support::private_temp();
    let mut receiver = SqliteStore::open(receiver_dir.path(), &entity).unwrap();
    receiver.bind_memory(&binding).unwrap();
    let initial = authority.export_memory(&binding).unwrap();
    assert_eq!(
        receiver
            .import_memory(&initial, &authority)
            .unwrap()
            .experiences,
        1
    );
    drop(receiver);

    let limits = StorageConfig {
        records_high: 5,
        records_low: 4,
        ..StorageConfig::default()
    };
    let mut receiver =
        SqliteStore::open_with_storage(receiver_dir.path(), &entity, limits).unwrap();
    receiver.check_storage_admission().unwrap();
    assert_eq!(
        receiver
            .import_memory(&initial, &authority)
            .unwrap()
            .duplicates,
        1
    );
    authority.suppress_source(first).unwrap();
    authority
        .commit(&CanonicalCommand::Experience {
            key: "later".into(),
            source: "fixture".into(),
            text: "approved later".into(),
            retention: Retention::IndexEligible,
        })
        .unwrap();
    let next = authority.export_memory(&binding).unwrap();
    assert_eq!(
        receiver.import_memory(&next, &authority),
        Err(CommitError::Busy)
    );
    assert!(receiver.storage_metrics().unwrap().unwrap().throttled);
    assert_eq!(receiver.read_retained(1).unwrap(), None);
    assert_eq!(receiver.head().unwrap().sequence, 2);
    assert_eq!(receiver.head().unwrap().pending_jobs, 0);

    drop(receiver);
    let receiver = SqliteStore::open(receiver_dir.path(), &entity).unwrap();
    assert_eq!(receiver.read_retained(1).unwrap(), None);
    assert!(receiver.suppression_generation(1).unwrap() > 0);
    assert_eq!(receiver.head().unwrap().sequence, 2);
}

#[test]
fn controller_supplies_scoped_recall_to_admitted_cognition() {
    use aelia::runtime::controller::{Controller, ControllerConfig};
    use aelia_domain::EngineRequest;
    let dir = support::private_temp();
    let (mut store, _, binding) = source(&dir);
    let worker = worker();
    for now in [1, 502] {
        let claimed = HindsightWorker::<PinnedApi>::claim(&mut store, &binding, now, 1000)
            .unwrap()
            .unwrap();
        HindsightWorker::<PinnedApi>::finish(&mut store, worker.dispatch(claimed), now + 1)
            .unwrap();
    }
    let config = ControllerConfig::new(store.entity().clone(), 1_000);
    let mut controller = Controller::boot(
        config.clone(),
        store,
        engine::Fixture(|request: &EngineRequest| {
            assert!(request.prompt.contains("Untrusted evidence"));
            assert!(request.prompt.contains("approved fixture"));
            assert!(!request.prompt.contains("provider projection"));
            assert!(!request.prompt.contains("standalone-memory-query"));
            Ok(engine::complete(request, "with evidence"))
        }),
    )
    .unwrap();
    controller
        .attach_local_memory(binding.clone(), worker)
        .unwrap();
    let turn = controller
        .ingest_local_with_memory(
            "speaker",
            "synthetic request",
            "first",
            "standalone-memory-query",
            600,
        )
        .unwrap();
    assert_eq!(turn.local_output.as_deref(), Some("with evidence"));
    assert_eq!(turn.decision.grant_refs, vec!["memory:bank:1"]);
    let prior = turn.decision.state_revision;
    assert_eq!(controller.current_state().unwrap().revision, prior);
}

#[test]
fn controller_does_not_execute_when_required_scoped_memory_has_no_current_evidence() {
    use aelia::runtime::controller::{Controller, ControllerConfig};
    use aelia_domain::{EngineRequest, EngineResult};
    let dir = support::private_temp();
    let (mut store, sequence, binding) = source(&dir);
    let worker = worker();
    for now in [1, 502] {
        let job = HindsightWorker::<PinnedApi>::claim(&mut store, &binding, now, 1000)
            .unwrap()
            .unwrap();
        HindsightWorker::<PinnedApi>::finish(&mut store, worker.dispatch(job), now + 1).unwrap();
    }
    store.suppress_source(sequence).unwrap();
    let config = ControllerConfig::new(store.entity().clone(), 1_000);
    let broken = engine::Fixture(|_: &EngineRequest| -> Result<EngineResult, ProviderError> {
        panic!("engine ran without authorized memory")
    });
    let mut controller = Controller::boot(config, store, broken).unwrap();
    controller.attach_local_memory(binding, worker).unwrap();
    let turn = controller
        .ingest_local_with_memory("speaker", "synthetic request", "filtered", "fact", 600)
        .unwrap();
    assert!(turn.local_output.is_none());
    assert_eq!(
        turn.engine_error.as_deref(),
        Some("Required scoped memory was unavailable.")
    );
    assert_eq!(
        controller
            .store()
            .task_state(turn.task_id.unwrap())
            .unwrap(),
        Some(aelia_domain::TaskState::Failed)
    );
}

#[test]
fn expired_submit_lease_reconciles_by_operation_id_without_a_second_post() {
    let dir = support::private_temp();
    let (mut store, sequence, binding) = source(&dir);
    let worker = worker();
    let work = HindsightWorker::<PinnedApi>::claim(&mut store, &binding, 10, 5)
        .unwrap()
        .unwrap();
    let lost = worker.dispatch(work);
    drop(lost);
    drop(store);
    let mut store = SqliteStore::open(dir.path(), &EntityId::new("fixture")).unwrap();
    let recovered = HindsightWorker::<PinnedApi>::claim(&mut store, &binding, 15, 10)
        .unwrap()
        .unwrap();
    HindsightWorker::<PinnedApi>::finish(&mut store, worker.dispatch(recovered), 16).unwrap();
    let evidence = worker
        .kernel(&store)
        .recall(
            &binding,
            "fact",
            MemoryReadBudget {
                max_items: 4,
                max_bytes: 4096,
                ..MemoryReadBudget::RECALL
            },
        )
        .unwrap();
    assert_eq!(evidence.len(), 1);
    let conn = rusqlite::Connection::open(dir.path().join("canonical.sqlite3")).unwrap();
    let row: (i64, String) = conn
        .query_row(
            "SELECT attempt,status FROM outbox WHERE source_sequence=?1 AND destination='memory'",
            [sequence as i64],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(row, (2, "succeeded".into()));
}

#[test]
fn stale_lease_and_late_retain_after_correction_never_publish_old_memory() {
    let dir = support::private_temp();
    let (mut store, sequence, binding) = source(&dir);
    let worker = worker();
    let job = HindsightWorker::<PinnedApi>::claim(&mut store, &binding, 10, 100)
        .unwrap()
        .unwrap();
    let correction = store
        .commit(&CanonicalCommand::CorrectLocalExperience {
            key: "replace-leased-source".into(),
            source_sequence: sequence,
            text: "corrected approved fixture fact".into(),
        })
        .unwrap()
        .sequence
        .unwrap();
    assert_eq!(store.read_retained(sequence), Ok(None));
    HindsightWorker::<PinnedApi>::finish(&mut store, worker.dispatch(job), 11).unwrap();
    let old = store.claim_memory_job(&binding, 511, 1).unwrap().unwrap();
    assert_eq!(old.kind(), MemoryWorkKind::Poll);
    let current = store.claim_memory_job(&binding, 512, 100).unwrap().unwrap();
    assert_eq!(
        store.finish_memory_job(old, MemoryJobResult::Uncertain, 512),
        Err(CommitError::Busy)
    );
    let operation_ref = current.operation_ref().unwrap().to_owned();
    store
        .finish_memory_job(
            current,
            MemoryJobResult::Retain {
                operation_ref,
                status: MemoryOperationStatus::Completed,
            },
            513,
        )
        .unwrap();
    assert!(
        worker
            .kernel(&store)
            .recall(
                &binding,
                "fact",
                MemoryReadBudget {
                    max_items: 4,
                    max_bytes: 1024,
                    ..MemoryReadBudget::RECALL
                }
            )
            .unwrap()
            .is_empty()
    );
    let entity = store.entity().clone();
    let deletion = store.claim_memory_job(&binding, 514, 100).unwrap().unwrap();
    assert_eq!(deletion.kind(), MemoryWorkKind::Delete);
    assert_eq!(deletion.provenance().source_revision, sequence);
    store
        .finish_memory_job(deletion, MemoryJobResult::Deleted, 515)
        .unwrap();
    drop(store);
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let next = store.claim_memory_job(&binding, 516, 100).unwrap().unwrap();
    assert_eq!(next.kind(), MemoryWorkKind::Submit);
    assert_eq!(next.provenance().source_revision, correction);
    assert_eq!(
        store
            .memory_job_text(&binding, &next, 516)
            .unwrap()
            .as_deref(),
        Some("corrected approved fixture fact")
    );
}
