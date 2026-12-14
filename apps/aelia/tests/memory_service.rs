mod support;

use aelia_domain::{EntityId, MemoryOperationStatus, Provenance, RecalledEvidence};
use aelia_infra::{
    provider::{hindsight::HindsightConfig, transport::ProviderTransport},
    storage::SqliteStore,
};
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn retain_polls_operation_and_recall_returns_scoped_provenance() {
    let calls = AtomicUsize::new(0);
    let transport = FakeTransport { calls: &calls };
    let config = HindsightConfig::from_env(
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
    );
    let status = config
        .retain_with_transport(
            &transport,
            "bank-a",
            "approved fact",
            &Provenance {
                source_id: "source-1".into(),
                source_revision: 2,
                deletion_generation: 3,
                scope: "bank-a".into(),
            },
        )
        .unwrap();
    assert_eq!(status, MemoryOperationStatus::Completed);
    assert_eq!(status, MemoryOperationStatus::Completed);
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
    fn post_json(
        &self,
        path: &str,
        _body: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(match path {
            "/v1/default/banks/bank-a/memories" => {
                json!({"success":true,"bank_id":"bank-a","items_count":1,"async":true,"operation_id":"op-1"})
            }
            "/v1/default/banks/bank-a/operations/op-1" => json!({"id":"op-1","status":"completed"}),
            "/v1/default/banks/bank-a/memories/recall" => {
                json!({"results":[{"id":"unit-1","text":"scoped fact","metadata":{"source_id":"source-1","source_revision":"2","deletion_generation":"3","scope":"bank-a"}}]})
            }
            _ => json!({}),
        })
    }
}
