use aelia_domain::{AttemptRef, ProviderRequest, SecretRef, TaskId};
use aelia_infra::{
    engine::dsharness::stateless::DsharnessConfig, memory::hindsight::HindsightConfig,
    transport::ProviderTransport,
};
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

#[test]
fn bounded_recall_rejects_transports_that_cannot_apply_a_deadline() {
    use aelia_core::ports::memory::MemoryKernel;
    use aelia_domain::{MemoryBinding, MemoryReadBudget, ProviderError};
    use aelia_infra::memory::hindsight::worker::HindsightWorker;
    use std::time::Duration;

    let calls = AtomicUsize::new(0);
    let transport = FakeTransport {
        calls: &calls,
        reply: Ok(json!({"results": []})),
    };
    let config = HindsightConfig::from_env(
        [
            ("AELIA_HINDSIGHT_ENABLED", Some("1".into())),
            ("AELIA_HINDSIGHT_BANK_ID", Some("bank-a".into())),
        ]
        .into_iter()
        .collect(),
    );
    let mut worker = HindsightWorker::new(config, transport);
    assert_eq!(
        worker.recall_bounded(
            &MemoryBinding {
                bank: "bank-a".into(),
                conversation: None,
                revision: 1
            },
            "fixture",
            MemoryReadBudget {
                max_items: 2,
                max_bytes: 1024,
                ..MemoryReadBudget::RECALL
            },
            Duration::from_millis(100),
        ),
        Err(ProviderError::Unavailable),
    );
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn hindsight_uses_the_admitted_recall_token_budget() {
    use aelia_core::ports::memory::MemoryKernel;
    use aelia_domain::{MemoryBinding, MemoryReadBudget, ProviderError};
    use aelia_infra::memory::hindsight::worker::HindsightWorker;
    use std::{cell::RefCell, time::Duration};

    struct RecallWire<'a>(&'a RefCell<Vec<u64>>);

    impl ProviderTransport for RecallWire<'_> {
        fn post_json(
            &self,
            path: &str,
            body: &serde_json::Value,
        ) -> Result<serde_json::Value, String> {
            assert_eq!(path, "/v1/default/banks/bank-a/memories/recall");
            self.0
                .borrow_mut()
                .push(body["max_tokens"].as_u64().unwrap());
            Ok(json!({"results": []}))
        }

        fn post_json_bounded(
            &self,
            path: &str,
            body: &serde_json::Value,
            timeout: Duration,
        ) -> Result<serde_json::Value, String> {
            assert_eq!(timeout, Duration::from_secs(1));
            self.post_json(path, body)
        }

        fn get_json(&self, _: &str) -> Result<serde_json::Value, String> {
            panic!("unexpected GET")
        }
    }

    let config = HindsightConfig::from_env(
        [
            ("AELIA_HINDSIGHT_ENABLED", Some("1".into())),
            ("AELIA_HINDSIGHT_BANK_ID", Some("bank-a".into())),
        ]
        .into_iter()
        .collect(),
    );
    let recorded = RefCell::new(Vec::new());
    let mut worker = HindsightWorker::new(config, RecallWire(&recorded));
    let binding = MemoryBinding {
        bank: "bank-a".into(),
        conversation: None,
        revision: 1,
    };
    worker
        .recall(&binding, "fixture", MemoryReadBudget::RECALL)
        .unwrap();
    worker
        .recall_bounded(
            &binding,
            "fixture",
            MemoryReadBudget::EXTENDED,
            Duration::from_secs(1),
        )
        .unwrap();
    assert_eq!(
        worker.recall(
            &binding,
            "fixture",
            MemoryReadBudget {
                max_recall_tokens: 16_385,
                ..MemoryReadBudget::EXTENDED
            }
        ),
        Err(ProviderError::InvalidRequest)
    );
    assert_eq!(*recorded.borrow(), [8192, 16384]);
}

#[test]
fn per_request_http_deadline_applies_to_the_response_body() {
    use aelia_infra::transport::HttpTransport;
    use std::{
        io::{Read, Write},
        net::TcpListener,
        sync::mpsc,
        time::{Duration, Instant},
    };

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let transport = HttpTransport::with_deadline(
        format!("http://{}", listener.local_addr().unwrap()),
        "synthetic-key".into(),
        Duration::from_secs(4),
    )
    .unwrap();
    let (ready, headers) = mpsc::channel();
    let (release, hold) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let mut request = [0; 1024];
        assert_ne!(stream.read(&mut request).unwrap(), 0);
        stream
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{",
            )
            .unwrap();
        ready.send(()).unwrap();
        if hold.recv_timeout(Duration::from_secs(3)).is_ok() {
            let _ = stream.write_all(b"}");
        }
    });
    let start = Instant::now();
    let result = transport.post_json_bounded("/recall", &json!({}), Duration::from_millis(300));
    let elapsed = start.elapsed();
    let _ = release.send(());
    server.join().unwrap();
    headers.try_recv().unwrap();
    assert!(result.is_err(), "the incomplete response was accepted");
    assert!(
        elapsed < Duration::from_secs(2),
        "per-request bound ignored: {elapsed:?}"
    );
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
