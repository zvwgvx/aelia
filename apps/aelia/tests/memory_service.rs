mod support;

use aelia_domain::{EntityId, MemoryOperationStatus, Provenance, ProviderError, RecalledEvidence};
use aelia_infra::{
    memory::hindsight::{HindsightConfig, document_id_for},
    storage::SqliteStore,
    transport::ProviderTransport,
};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

fn enabled_config() -> HindsightConfig {
    HindsightConfig::from_env(
        [
            ("AELIA_HINDSIGHT_ENABLED", Some("1".to_owned())),
            (
                "AELIA_HINDSIGHT_BASE_URL",
                Some("http://127.0.0.1:9".to_owned()),
            ),
            ("AELIA_HINDSIGHT_BANK_ID", Some("bank-a".to_owned())),
            (
                "AELIA_HINDSIGHT_API_KEY_REF",
                Some("env:AELIA_TEST_HINDSIGHT_KEY".to_owned()),
            ),
        ]
        .into_iter()
        .collect(),
    )
}

fn provenance() -> Provenance {
    Provenance {
        source_id: "source-1".into(),
        source_revision: 2,
        deletion_generation: 3,
        scope: "bank-a".into(),
    }
}

#[test]
fn retain_polls_operation_and_recall_returns_scoped_provenance() {
    let calls = AtomicUsize::new(0);
    let transport = FakeTransport { calls: &calls };
    let config = enabled_config();
    let outcome = config
        .retain_with_transport(&transport, "bank-a", "approved fact", &provenance())
        .unwrap();
    assert_eq!(outcome.status, MemoryOperationStatus::Completed);
    // Client operation_id is deterministic per (bank, document) and the
    // document_id carries revision+generation (idempotent resubmission).
    assert_eq!(
        outcome.document_id, "source-1@2#3",
        "document_id must be {{source}}@{{revision}}#{{generation}}"
    );
    assert!(
        outcome.operation_id.contains('-'),
        "operation_id must be a UUID: {}",
        outcome.operation_id
    );
    assert_eq!(document_id_for(&provenance()), outcome.document_id);
    // Exactly one POST (retain) + one GET (poll). GET is get_json now.
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let recalled = config
        .recall_with_transport(&transport, "bank-a", "query", 4)
        .unwrap();
    assert_eq!(recalled.len(), 1);
    assert_eq!(recalled[0].provenance.source_id, "source-1");
    assert_eq!(recalled[0].provenance.source_revision, 2);
    assert_eq!(recalled[0].provenance.deletion_generation, 3);
    assert_eq!(recalled[0].bank_id, "bank-a");
    let _typed: &RecalledEvidence = &recalled[0];
}

#[test]
fn retain_sends_client_operation_id_and_versioned_document_id() {
    let body = std::sync::Mutex::new(serde_json::Value::Null);
    let transport = CapturingTransport { body: &body };
    let config = enabled_config();
    let outcome = config
        .retain_with_transport(&transport, "bank-a", "approved fact", &provenance())
        .unwrap();
    let sent = body.lock().unwrap().clone();
    let sent_op = sent
        .pointer("/operation_id")
        .and_then(|v| v.as_str())
        .unwrap();
    assert_eq!(sent_op, outcome.operation_id);
    assert_eq!(
        sent.pointer("/items/0/document_id")
            .and_then(|v| v.as_str()),
        Some("source-1@2#3")
    );
    assert_eq!(
        sent.pointer("/items/0/metadata/source_revision")
            .and_then(|v| v.as_str()),
        Some("2")
    );
    assert_eq!(sent.pointer("/async").and_then(|v| v.as_bool()), Some(true));
}

#[test]
fn poll_deadline_exhaustion_preserves_pending_never_ambiguous() {
    let calls = AtomicUsize::new(0);
    let transport = PendingTransport { calls: &calls };
    // Tiny budget: deadline exhausts while still pending.
    let config =
        enabled_config().with_poll_budget(Duration::from_millis(30), Duration::from_millis(1));
    let outcome = config
        .retain_with_transport(&transport, "bank-a", "approved fact", &provenance())
        .expect("deadline exhaustion must be a value, not Ambiguous");
    assert_eq!(outcome.status, MemoryOperationStatus::Pending);
    assert_eq!(outcome.document_id, "source-1@2#3");
    assert!(!outcome.operation_id.is_empty());
}

#[test]
fn failed_and_cancelled_operations_are_distinguished() {
    let config = enabled_config();
    let failed = TerminalTransport { status: "failed" };
    assert_eq!(
        config.retain_with_transport(&failed, "bank-a", "approved fact", &provenance()),
        Err(ProviderError::OperationFailed(failed_op_id()))
    );
    let cancelled = TerminalTransport {
        status: "cancelled",
    };
    assert_eq!(
        config.retain_with_transport(&cancelled, "bank-a", "approved fact", &provenance()),
        Err(ProviderError::OperationCancelled)
    );
}

fn failed_op_id() -> String {
    // The fake echoes the request's operation_id; read it back from a
    // capturing run is overkill — assert prefix behaviour instead via
    // the deterministic id by re-deriving through a successful retain.
    // Simpler: Failed carries the operation_id we sent, which the echo
    // mirrors. Compute it the same way the adapter does is private, so
    // assert on shape in the test below via a capturing transport.
    // This helper is replaced by expect_op_id() using capture.
    expect_op_id()
}

fn expect_op_id() -> String {
    CAPTURED_OP_ID
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_else(|| "op-unknown".to_owned())
}

static CAPTURED_OP_ID: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

#[test]
fn reflect_requires_based_on_evidence_with_provenance() {
    let config = enabled_config();
    let good = FakeTransport {
        calls: &AtomicUsize::new(0),
    };
    let (text, evidence) = config
        .reflect_with_transport(&good, "bank-a", "what do I know?")
        .unwrap();
    assert!(!text.is_empty());
    assert_eq!(evidence.len(), 1);
    assert_eq!(evidence[0].provenance.source_id, "source-1");
    assert_eq!(evidence[0].document_id.as_deref(), Some("source-1@2#3"));

    // Evidence-free reflect (no include.facts honored / no based_on)
    // must be rejected, never adopted.
    let bare = BareReflectTransport;
    assert_eq!(
        config.reflect_with_transport(&bare, "bank-a", "q"),
        Err(ProviderError::ProvenanceMissing)
    );
    // Facts without lineage (no id/document_id) are also rejected.
    let lineage_free = LineageFreeReflectTransport;
    assert_eq!(
        config.reflect_with_transport(&lineage_free, "bank-a", "q"),
        Err(ProviderError::ProvenanceMissing)
    );
}

#[test]
fn generation_suppression_drops_late_retain_result_before_local_read() {
    let dir = support::private_temp();
    let mut store = SqliteStore::open(dir.path(), &EntityId::new("aelia")).unwrap();
    let outcome = store
        .commit(&aelia_domain::CanonicalCommand::Experience {
            key: "record".into(),
            source: "fixture".into(),
            text: "synthetic".into(),
            retention: aelia_domain::Retention::IndexEligible,
        })
        .unwrap();
    let source = outcome.sequence.unwrap();
    store.suppress_source(source).unwrap();
    let calls = AtomicUsize::new(0);
    let transport = FakeTransport { calls: &calls };
    let config = HindsightConfig::from_env(
        [
            ("AELIA_HINDSIGHT_ENABLED", Some("1".to_owned())),
            ("AELIA_HINDSIGHT_BANK_ID", Some("bank-a".to_owned())),
        ]
        .into_iter()
        .collect(),
    );
    let generation = store.suppression_generation(source).unwrap();
    let stale = Provenance {
        source_id: "source-1".into(),
        source_revision: 1,
        deletion_generation: generation.saturating_sub(1),
        scope: "bank-a".into(),
    };
    let current_generation = store.suppression_generation(source).unwrap();
    assert!(generation > 0);
    assert!(
        config
            .retain_if_current(&transport, "bank-a", "approved fact", &stale, generation)
            .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(current_generation, generation);
}

struct FakeTransport<'a> {
    calls: &'a AtomicUsize,
}
impl ProviderTransport for FakeTransport<'_> {
    fn post_json(&self, path: &str, body: &serde_json::Value) -> Result<serde_json::Value, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(match path {
            "/v1/default/banks/bank-a/memories" => {
                // Real RetainResponse shape: no `status` field; poll via GET.
                json!({"success":true,"bank_id":"bank-a","items_count":1,"async":true,
                       "operation_id": body.pointer("/operation_id").cloned().unwrap_or(json!("op-1"))})
            }
            "/v1/default/banks/bank-a/memories/recall" => {
                json!({"results":[{"id":"unit-1","text":"scoped fact","document_id":"source-1@2#3","metadata":{"source_id":"source-1","source_revision":"2","deletion_generation":"3","scope":"bank-a"}}]})
            }
            "/v1/default/banks/bank-a/reflect" => {
                assert_eq!(body.pointer("/include/facts").cloned(), Some(json!({})));
                json!({"text":"reflected answer","based_on":{"memories":[{"id":"unit-1","text":"scoped fact","document_id":"source-1@2#3","metadata":{"source_id":"source-1","source_revision":"2","deletion_generation":"3","scope":"bank-a"}}]}})
            }
            _ => json!({}),
        })
    }
    fn get_json(&self, path: &str) -> Result<serde_json::Value, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert!(
            path.starts_with("/v1/default/banks/bank-a/operations/"),
            "poll must be GET on operations: {path}"
        );
        Ok(json!({"operation_id":"op-1","status":"completed"}))
    }
}

struct CapturingTransport<'a> {
    body: &'a std::sync::Mutex<serde_json::Value>,
}
impl ProviderTransport for CapturingTransport<'_> {
    fn post_json(
        &self,
        _path: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        *self.body.lock().unwrap() = body.clone();
        if let Some(op) = body.pointer("/operation_id").and_then(|v| v.as_str()) {
            *CAPTURED_OP_ID.lock().unwrap() = Some(op.to_owned());
        }
        Ok(
            json!({"success":true,"bank_id":"bank-a","items_count":1,"async":true,
                  "operation_id": body.pointer("/operation_id").cloned().unwrap_or(json!("op-1"))}),
        )
    }
    fn get_json(&self, _path: &str) -> Result<serde_json::Value, String> {
        Ok(json!({"operation_id":"op-1","status":"completed"}))
    }
}

struct PendingTransport<'a> {
    calls: &'a AtomicUsize,
}
impl ProviderTransport for PendingTransport<'_> {
    fn post_json(
        &self,
        _path: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(
            json!({"success":true,"bank_id":"bank-a","items_count":1,"async":true,
                  "operation_id": body.pointer("/operation_id").cloned().unwrap_or(json!("op-1"))}),
        )
    }
    fn get_json(&self, _path: &str) -> Result<serde_json::Value, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"operation_id":"op-1","status":"pending"}))
    }
}

struct TerminalTransport {
    status: &'static str,
}
impl ProviderTransport for TerminalTransport {
    fn post_json(
        &self,
        _path: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        if let Some(op) = body.pointer("/operation_id").and_then(|v| v.as_str()) {
            *CAPTURED_OP_ID.lock().unwrap() = Some(op.to_owned());
        }
        Ok(
            json!({"success":true,"bank_id":"bank-a","items_count":1,"async":true,
                  "operation_id": body.pointer("/operation_id").cloned().unwrap_or(json!("op-1"))}),
        )
    }
    fn get_json(&self, _path: &str) -> Result<serde_json::Value, String> {
        Ok(json!({"operation_id":"op-1","status": self.status}))
    }
}

struct BareReflectTransport;
impl ProviderTransport for BareReflectTransport {
    fn post_json(
        &self,
        _path: &str,
        _body: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        Ok(json!({"text":"answer with no evidence"}))
    }
}

struct LineageFreeReflectTransport;
impl ProviderTransport for LineageFreeReflectTransport {
    fn post_json(
        &self,
        _path: &str,
        _body: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        Ok(
            json!({"text":"answer","based_on":{"memories":[{"text":"fact","metadata":{"source_id":"source-1","source_revision":"2","deletion_generation":"3","scope":"bank-a"}}]}}),
        )
    }
}
