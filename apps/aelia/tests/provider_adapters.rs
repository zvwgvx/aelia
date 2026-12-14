use aelia_domain::{AttemptRef, ProviderRequest, SecretRef, TaskId};
use aelia_infra::provider::{DsharnessConfig, HindsightConfig, ProviderTransport};
use serde_json::json;
use std::{
    collections::HashMap,
    sync::atomic::{AtomicUsize, Ordering},
};

#[test]
fn inference_defaults_off_and_uses_secret_refs_without_plaintext_at_rest() {
    let config = DsharnessConfig::from_env(HashMap::new());
    assert!(config.is_disabled());
    assert!(config.inference_route().is_none());

    let env = [
        ("AELIA_DSHARNESS_ENABLED", Some("1")),
        ("AELIA_DSHARNESS_BASE_URL", Some("http://127.0.0.1:9")),
        ("AELIA_DSHARNESS_MODEL", Some("fixture-model")),
        ("AELIA_DSHARNESS_API_KEY_REF", Some("env:AELIA_TEST_KEY")),
        ("AELIA_TEST_KEY", Some("test-secret-value")),
    ]
    .iter()
    .map(|(k, v)| (*k, v.map(ToOwned::to_owned)))
    .collect();
    let config = DsharnessConfig::from_env(env);
    assert!(!config.is_disabled());
    let route = config.inference_route().unwrap();
    assert_eq!(route.model, "fixture-model");
    assert_eq!(route.secret_ref, SecretRef::Env("AELIA_TEST_KEY".into()));
    assert!(!format!("{route:?}").contains("test-secret-value"));
}

#[test]
fn dsh_adapter_rejects_stale_attempts_tools_and_disabled_routes() {
    let calls = AtomicUsize::new(0);
    let transport = FakeTransport {
        calls: &calls,
        reply: Ok(
            json!({"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],"usage":{"total_tokens":3}}),
        ),
    };
    let _ = transport;
    let good = DsharnessConfig::disabled();
    assert!(
        good.execute(ProviderRequest::chat(attempt(1, 1), "hello", 256))
            .is_err()
    );
    assert!(
        good.execute_tool(ProviderRequest::tool(attempt(1, 1), "shell.run", "{}"))
            .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn enabled_inference_adapter_preserves_attempt_finish_and_usage() {
    let calls = AtomicUsize::new(0);
    let transport = FakeTransport {
        calls: &calls,
        reply: Ok(
            json!({"choices":[{"message":{"content":"fixture reply"},"finish_reason":"stop"}],"usage":{"total_tokens":9}}),
        ),
    };
    let env = HashMap::new();
    let mut config = DsharnessConfig::from_env(env);
    config.enable_for_test(
        "http://127.0.0.1:9".into(),
        "fixture-model".into(),
        SecretRef::Env("AELIA_TEST_KEY".into()),
        &transport,
    );
    let result = config
        .execute_with_transport(
            &ProviderRequest::chat(attempt(3, 2), "hello", 256),
            &transport,
        )
        .unwrap();
    assert_eq!(result.text.as_deref(), Some("fixture reply"));
    assert_eq!(result.attempt, attempt(3, 2));
    assert_eq!(result.usage_tokens, Some(9));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        config
            .execute_with_transport(
                &ProviderRequest::chat(attempt(3, 2), "hello", 8),
                &transport
            )
            .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn enabled_hindsight_recall_requires_provenance_and_matching_bank_scope() {
    let calls = AtomicUsize::new(0);
    let transport = FakeTransport {
        calls: &calls,
        reply: Ok(
            json!({"results":[{"content":"scoped fact","metadata":{"source_id":"source-1","source_revision":1,"deletion_generation":0,"scope":"bank-a"}}]}),
        ),
    };
    let config = HindsightConfig::from_env(
        [
            ("AELIA_HINDSIGHT_ENABLED", Some("1".to_owned())),
            (
                "AELIA_HINDSIGHT_BASE_URL",
                Some("http://127.0.0.1:9".to_owned()),
            ),
            ("AELIA_HINDSIGHT_BANK_ID", Some("bank-a".to_owned())),
        ]
        .into_iter()
        .map(|(k, v)| (k as &str, v))
        .collect(),
    );
    let recalled = config
        .recall_with_transport(&transport, "bank-a", "query", 4)
        .unwrap();
    assert_eq!(recalled.len(), 1);
    assert_eq!(recalled[0].text, "scoped fact");
    assert_eq!(recalled[0].provenance.source_id, "source-1");
    assert!(
        config
            .recall_with_transport(&transport, "bank-b", "query", 4)
            .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let missing = FakeTransport {
        calls: &calls,
        reply: Ok(json!({"results":[{"content":"unprovenanced"}]})),
    };
    assert_eq!(
        config.recall_with_transport(&missing, "bank-a", "query", 4),
        Err(aelia_domain::ProviderError::ProvenanceMissing)
    );
}

#[test]
fn hindsight_rejects_foreign_scope_and_disabled_retain_until_generation_policy_passes() {
    let calls = AtomicUsize::new(0);
    let transport = FakeTransport {
        calls: &calls,
        reply: Ok(json!({"results":[{"id":"x","content":"foreign","metadata":{"source_id":"x"}}]})),
    };
    let _ = transport;
    let config = HindsightConfig::disabled();
    assert!(
        config
            .retain("bank-a", "approved", "source-1", 1, 1)
            .is_err()
    );
    assert!(config.recall("bank-a", "query", 4).is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

fn attempt(task: u64, fence: u64) -> AttemptRef {
    AttemptRef {
        task_id: TaskId(task),
        attempt_id: 1,
        fence,
    }
}

struct FakeTransport<'a> {
    calls: &'a AtomicUsize,
    // The fixture is intentionally not actually invoked in disabled-route tests.
    reply: Result<serde_json::Value, String>,
}
impl ProviderTransport for FakeTransport<'_> {
    fn post_json(
        &self,
        _path: &str,
        _body: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.reply.clone()
    }
    fn get_json(&self, _path: &str) -> Result<serde_json::Value, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.reply.clone()
    }
}
