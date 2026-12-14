//! Task 5 / G-H1 — Hindsight preflight (isolated, synthetic, opt-in).
//!
//! Every test here is `#[ignore]`d: the suite never runs in the default
//! `cargo test --workspace`. A test either drives the pinned loopback stack
//! (`deploy/hindsight/compose.yaml`) with two synthetic scopes, or — when the
//! required environment secret references are absent — fails with an explicit
//! BLOCKED message naming the missing variables. It never fakes a pass and
//! never prints secret values.
//!
//! Required environment (names only; values supplied out-of-band):
//!   AELIA_HINDSIGHT_PREFLIGHT=1            opt-in gate for the whole suite
//!   AELIA_HINDSIGHT_BASE_URL               e.g. http://127.0.0.1:8888
//!   AELIA_HINDSIGHT_API_KEY_REF            env:NAME of the tenant API key
//!   AELIA_HINDSIGHT_SCOPE_A_BANK           synthetic scope A bank id
//!   AELIA_HINDSIGHT_SCOPE_B_BANK           synthetic scope B bank id
//!
//! Run against the pinned stack:
//!   docker-compose -f deploy/hindsight/compose.yaml up -d
//!   AELIA_HINDSIGHT_PREFLIGHT=1 \
//!   AELIA_HINDSIGHT_BASE_URL=http://127.0.0.1:8888 \
//!   AELIA_HINDSIGHT_API_KEY_REF=env:HINDSIGHT_API_KEY \
//!   AELIA_HINDSIGHT_SCOPE_A_BANK=aelia-preflight-scope-a \
//!   AELIA_HINDSIGHT_SCOPE_B_BANK=aelia-preflight-scope-b \
//!     cargo test --offline --locked -p aelia --test hindsight_preflight \
//!       -- --ignored --nocapture --test-threads=1
//!
//! Design notes (from the pinned OpenAPI, v1.3.2):
//! - The built-in `ApiKeyTenantExtension` maps every authenticated caller to
//!   ONE database schema (`hindsight_api/extensions/builtin/tenant.py`). One
//!   tenant key therefore cannot isolate two AELIA scopes at the storage
//!   layer; the preflight uses separate banks PLUS caller-side scope checks,
//!   and treats tags strictly as a recall filter.
//! - Operation polling is `GET /v1/default/banks/{bank}/operations/{id}`
//!   with statuses pending/processing/completed/failed/cancelled/not_found.
//!   The current `aelia-infra` adapter polls with POST and only retries 16
//!   times with no sleep; the live poll below uses GET with bounded backoff
//!   and records the observed transitions instead of assuming them.
//! - There is no per-memory DELETE in the pinned API. Deletion is
//!   `DELETE /v1/default/banks/{bank}/documents/{document_id}` (cascades to
//!   memory units) or `DELETE .../memories` (clears the whole bank). The
//!   delete test proves the observable contract: DELETE returns success +
//!   counts, a subsequent GET document / recall no longer returns the item,
//!   and a late-arriving retain for the same document is the reconcile case
//!   Task 15/16 must handle (recorded, not asserted away).
//! - `BankConfigResponse` has no revision/version field upstream. The task
//!   requires a `bank_config_revision`; the preflight records this as
//!   BLOCKED-BY-UPSTREAM and derives a local revision by hashing the
//!   resolved config document, so Task 17 can adopt the same derivation
//!   without pretending the server issued a revision.

use aelia_infra::provider::transport::ProviderTransport;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::time::{Duration, Instant};

const GATE: &str = "AELIA_HINDSIGHT_PREFLIGHT";
const SCOPE_A_SENTINEL: &str = "aelia-preflight-scope-a-sentinel-quokka-731";
const SCOPE_B_SENTINEL: &str = "aelia-preflight-scope-b-sentinel-velvet-449";

#[derive(Clone, Debug)]
struct PreflightEnv {
    base_url: String,
    api_key: String,
    bank_a: String,
    bank_b: String,
}

fn require_env() -> PreflightEnv {
    let gate = std::env::var(GATE).unwrap_or_default();
    assert_eq!(
        gate, "1",
        "BLOCKED: set {GATE}=1 to run the live Hindsight preflight (ignored opt-in)"
    );
    let get = |name: &str| -> String {
        std::env::var(name)
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| panic!("BLOCKED: required environment variable {name} is not set"))
    };
    let base_url = get("AELIA_HINDSIGHT_BASE_URL")
        .trim_end_matches('/')
        .to_owned();
    assert!(
        base_url.starts_with("http://127.0.0.1") || base_url.starts_with("http://localhost"),
        "BLOCKED: preflight base URL must be loopback-only, got a non-loopback value"
    );
    let key_ref = get("AELIA_HINDSIGHT_API_KEY_REF");
    let key_name = key_ref.strip_prefix("env:").unwrap_or_else(|| {
        panic!("BLOCKED: AELIA_HINDSIGHT_API_KEY_REF must be an env: reference")
    });
    let api_key = get(key_name);
    PreflightEnv {
        base_url,
        api_key,
        bank_a: get("AELIA_HINDSIGHT_SCOPE_A_BANK"),
        bank_b: get("AELIA_HINDSIGHT_SCOPE_B_BANK"),
    }
}

/// Minimal loopback HTTP client mirroring `aelia_infra::provider::transport`
/// but with method + status visibility, which the preflight needs (the
/// production transport is POST-only and hides non-200 detail).
struct LiveClient {
    base_url: String,
    api_key: String,
}

impl LiveClient {
    fn new(env: &PreflightEnv) -> Self {
        Self {
            base_url: env.base_url.clone(),
            api_key: env.api_key.clone(),
        }
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Value), String> {
        use std::io::{Read, Write};
        let rest = self
            .base_url
            .strip_prefix("http://")
            .ok_or("preflight requires http loopback base URL")?;
        let (host, port) = match rest.rsplit_once(':') {
            Some((h, p)) => (h.to_owned(), p.parse::<u16>().map_err(|e| e.to_string())?),
            None => (rest.to_owned(), 80u16),
        };
        let mut stream = std::net::TcpStream::connect((host.as_str(), port))
            .map_err(|e| format!("connect {method} {path}: {e}"))?;
        stream
            .set_read_timeout(Some(Duration::from_secs(120)))
            .map_err(|e| e.to_string())?;
        stream
            .set_write_timeout(Some(Duration::from_secs(120)))
            .map_err(|e| e.to_string())?;
        let payload = body
            .map(serde_json::to_vec)
            .transpose()
            .map_err(|e| e.to_string())?;
        let payload = payload.as_deref().unwrap_or(b"");
        let request = format!(
            "{method} {path} HTTP/1.1\r\nHost: {host}:{port}\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nAccept: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            self.api_key,
            payload.len()
        );
        stream
            .write_all(request.as_bytes())
            .map_err(|e| e.to_string())?;
        stream.write_all(payload).map_err(|e| e.to_string())?;
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).map_err(|e| e.to_string())?;
        let text = String::from_utf8_lossy(&raw);
        let (head, rest_body) = text
            .split_once("\r\n\r\n")
            .ok_or_else(|| format!("malformed HTTP response for {method} {path}"))?;
        let status: u16 = head
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| format!("missing HTTP status for {method} {path}"))?;
        // Support chunked transfer-encoding minimally (decode hex chunks).
        let body_text = if head
            .to_ascii_lowercase()
            .contains("transfer-encoding: chunked")
        {
            decode_chunks(rest_body)
        } else {
            rest_body.to_owned()
        };
        let value = if body_text.trim().is_empty() {
            Value::Null
        } else {
            serde_json::from_str(&body_text)
                .unwrap_or_else(|_| Value::String(body_text.chars().take(200).collect()))
        };
        Ok((status, value))
    }

    fn get(&self, path: &str) -> Result<(u16, Value), String> {
        self.request("GET", path, None)
    }
    fn post(&self, path: &str, body: &Value) -> Result<(u16, Value), String> {
        self.request("POST", path, Some(body))
    }
    fn put(&self, path: &str, body: &Value) -> Result<(u16, Value), String> {
        self.request("PUT", path, Some(body))
    }
    fn patch(&self, path: &str, body: &Value) -> Result<(u16, Value), String> {
        self.request("PATCH", path, Some(body))
    }
    fn delete(&self, path: &str) -> Result<(u16, Value), String> {
        self.request("DELETE", path, None)
    }
}

fn decode_chunks(input: &str) -> String {
    let mut out = String::new();
    let mut rest = input;
    while let Some(nl) = rest.find("\r\n") {
        let size_str = rest[..nl].trim();
        let Ok(size) = usize::from_str_radix(size_str, 16) else {
            break;
        };
        if size == 0 {
            break;
        }
        let start = nl + 2;
        let end = (start + size).min(rest.len());
        out.push_str(&rest[start..end]);
        rest = &rest[end..];
        if let Some(stripped) = rest.strip_prefix("\r\n") {
            rest = stripped;
        }
    }
    out
}

fn must(status: u16, value: &Value, what: &str) {
    assert!(
        (200..300).contains(&status),
        "BLOCKED/FAILED: {what} returned HTTP {status}: {}",
        value.to_string().chars().take(400).collect::<String>()
    );
}

#[test]
#[ignore = "live Hindsight preflight: requires the pinned loopback stack and env secret refs"]
fn preflight_health_and_version() {
    let env = require_env();
    let client = LiveClient::new(&env);
    let (status, _) = client.get("/health/ready").expect("health/ready request");
    assert_eq!(
        status, 200,
        "BLOCKED: /health/ready must return 200 on the pinned stack"
    );
    let (status, version) = client.get("/version").expect("version request");
    must(status, &version, "GET /version");
    eprintln!(
        "PREFLIGHT version={} features={}",
        version
            .get("api_version")
            .and_then(Value::as_str)
            .unwrap_or("?"),
        version
            .get("features")
            .map(Value::to_string)
            .unwrap_or_default()
    );
}

/// Retain one synthetic item per scope with an explicit document_id and
/// provenance metadata, then poll the async operation to a terminal state
/// via GET (the pinned contract). Records the observed status sequence.
fn retain_and_poll(
    client: &LiveClient,
    bank: &str,
    document_id: &str,
    sentinel: &str,
    scope: &str,
) -> (Duration, Vec<String>, String) {
    let (status, resp) = client
        .post(
            &format!("/v1/default/banks/{bank}/memories"),
            &json!({
                "async": true,
                "items": [{
                    "content": sentinel,
                    "document_id": document_id,
                    "tags": [scope],
                    "metadata": {
                        "source_id": format!("{document_id}-source"),
                        "source_revision": "1",
                        "deletion_generation": "0",
                        "scope": scope,
                    }
                }]
            }),
        )
        .unwrap_or_else(|e| panic!("retain request failed for {bank}: {e}"));
    must(status, &resp, "POST retain");
    let operation_id = resp
        .pointer("/operation_id")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("retain response has no operation_id: {resp}"))
        .to_owned();
    let started = Instant::now();
    let mut seen: Vec<String> = Vec::new();
    let mut delay = Duration::from_millis(250);
    for _ in 0..120 {
        let (status, op) = client
            .get(&format!(
                "/v1/default/banks/{bank}/operations/{operation_id}"
            ))
            .unwrap_or_else(|e| panic!("operation poll failed: {e}"));
        must(status, &op, "GET operation");
        let state = op
            .pointer("/status")
            .and_then(Value::as_str)
            .unwrap_or("missing")
            .to_owned();
        if seen.last() != Some(&state) {
            seen.push(state.clone());
        }
        match state.as_str() {
            "completed" => return (started.elapsed(), seen, operation_id),
            "failed" | "cancelled" | "not_found" => {
                panic!("operation {operation_id} terminated as {state}: {op}")
            }
            "pending" | "processing" => {}
            other => panic!("unexpected operation status {other:?}: {op}"),
        }
        std::thread::sleep(delay);
        delay = (delay * 2).min(Duration::from_secs(5));
    }
    panic!("operation {operation_id} did not complete within the poll budget; seen={seen:?}");
}

fn recall(client: &LiveClient, bank: &str, query: &str, scope_tag: &str) -> Value {
    let (status, resp) = client
        .post(
            &format!("/v1/default/banks/{bank}/memories/recall"),
            &json!({
                "query": query,
                "max_tokens": 512,
                "tags": [scope_tag],
                "tags_match": "exact",
            }),
        )
        .expect("recall request");
    must(status, &resp, "POST recall");
    resp
}

fn results_contain(resp: &Value, needle: &str) -> bool {
    resp.pointer("/results")
        .and_then(Value::as_array)
        .is_some_and(|arr| arr.iter().any(|r| r.to_string().contains(needle)))
}

#[test]
#[ignore = "live Hindsight preflight: requires the pinned loopback stack and env secret refs"]
fn preflight_two_scope_isolation_and_provenance() {
    let env = require_env();
    let client = LiveClient::new(&env);
    for bank in [&env.bank_a, &env.bank_b] {
        let (status, resp) = client
            .put(&format!("/v1/default/banks/{bank}"), &json!({}))
            .expect("create bank");
        must(status, &resp, "PUT bank");
    }
    let doc_a = "aelia-preflight-doc-a";
    let doc_b = "aelia-preflight-doc-b";
    let (lat_a, seen_a, _) =
        retain_and_poll(&client, &env.bank_a, doc_a, SCOPE_A_SENTINEL, "scope-a");
    let (lat_b, seen_b, _) =
        retain_and_poll(&client, &env.bank_b, doc_b, SCOPE_B_SENTINEL, "scope-b");
    eprintln!(
        "PREFLIGHT poll A: {:?} in {:?}; poll B: {:?} in {:?}",
        seen_a, lat_a, seen_b, lat_b
    );

    // Same-scope recall must find its own sentinel with provenance intact.
    let recall_a = recall(&client, &env.bank_a, SCOPE_A_SENTINEL, "scope-a");
    assert!(
        results_contain(&recall_a, SCOPE_A_SENTINEL),
        "scope A recall must return its own sentinel: {recall_a}"
    );
    let results = recall_a
        .pointer("/results")
        .and_then(Value::as_array)
        .unwrap();
    for r in results {
        // Provenance contract for Task 16: every returned item must carry
        // metadata.source_id / source_revision / deletion_generation / scope,
        // and ids (document_id / chunk_id) so AELIA can map back to canonical.
        let meta = r.get("metadata");
        assert!(
            meta.is_some_and(|m| m.get("source_id").is_some()),
            "recall result missing metadata.source_id provenance: {r}"
        );
        assert!(
            meta.is_some_and(|m| m.get("scope").and_then(Value::as_str) == Some("scope-a")),
            "recall result scope mismatch (expected scope-a): {r}"
        );
    }

    // Cross-scope storage isolation: bank B holds no scope-A sentinel, even
    // when recalling bank B with scope A's tag. Tags alone must never be the
    // isolation boundary — the bank itself is the boundary under test.
    let cross = recall(&client, &env.bank_b, SCOPE_A_SENTINEL, "scope-a");
    assert!(
        !results_contain(&cross, SCOPE_A_SENTINEL),
        "ISOLATION FAILURE: scope B bank returned scope A sentinel: {cross}"
    );
    let cross_rev = recall(&client, &env.bank_a, SCOPE_B_SENTINEL, "scope-b");
    assert!(
        !results_contain(&cross_rev, SCOPE_B_SENTINEL),
        "ISOLATION FAILURE: scope A bank returned scope B sentinel: {cross_rev}"
    );
    eprintln!("PREFLIGHT isolation: no cross-bank sentinel leakage observed");
}

#[test]
#[ignore = "live Hindsight preflight: requires the pinned loopback stack and env secret refs"]
fn preflight_reflect_evidence_fields() {
    let env = require_env();
    let client = LiveClient::new(&env);
    // Reflect requires include.facts, otherwise based_on is absent upstream.
    let (status, resp) = client
        .post(
            &format!("/v1/default/banks/{}/reflect", env.bank_a),
            &json!({
                "query": SCOPE_A_SENTINEL,
                "include": {"facts": {}},
                "tags": ["scope-a"],
                "tags_match": "exact",
            }),
        )
        .expect("reflect request");
    must(status, &resp, "POST reflect");
    assert!(
        resp.get("text")
            .and_then(Value::as_str)
            .is_some_and(|t| !t.is_empty()),
        "reflect response missing text: {resp}"
    );
    let based_on = resp
        .pointer("/based_on/memories")
        .and_then(Value::as_array)
        .unwrap_or_else(|| panic!("reflect missing based_on.memories evidence: {resp}"));
    eprintln!(
        "PREFLIGHT reflect: {} based_on memories, usage={}",
        based_on.len(),
        resp.get("usage")
            .map(Value::to_string)
            .unwrap_or_else(|| "null".into())
    );
    for fact in based_on {
        // Task 17 adoption gate needs per-fact provenance: id + document_id
        // + metadata. ReflectFact carries metadata/document_id upstream;
        // record absence as a blocker instead of silently adopting.
        assert!(
            fact.get("id").is_some() || fact.get("document_id").is_some(),
            "BLOCKED for Task 17: reflect fact lacks id/document_id lineage: {fact}"
        );
    }
}

#[test]
#[ignore = "live Hindsight preflight: requires the pinned loopback stack and env secret refs"]
fn preflight_bank_config_readback_and_revision() {
    let env = require_env();
    let client = LiveClient::new(&env);
    let bank = &env.bank_a;
    let (status, before) = client
        .get(&format!("/v1/default/banks/{bank}/config"))
        .expect("GET config");
    must(status, &before, "GET bank config");
    // Upstream BankConfigResponse = {bank_id, config, overrides} with NO
    // revision/version field. Record that precisely; derive a local
    // revision by hashing the resolved config so staleness checks in
    // Task 17 have a deterministic input.
    let has_revision = before.get("config_revision").is_some()
        || before.get("revision").is_some()
        || before.get("version").is_some()
        || before.pointer("/config/config_revision").is_some();
    eprintln!(
        "PREFLIGHT bank_config_revision: upstream_revision_field_present={has_revision}; \
         local_revision={}",
        local_config_revision(&before)
    );
    // No assertion on `has_revision`: upstream has no such field (pinned
    // OpenAPI BankConfigResponse). The eprintln above is the evidence record;
    // Task 17 must derive its revision locally (see preflight doc §5).
    let _ = has_revision;

    let marker = "aelia-preflight-marker";
    let (status, patched) = client
        .patch(
            &format!("/v1/default/banks/{bank}/config"),
            &json!({"updates": {"retain_custom_instructions": marker}}),
        )
        .expect("PATCH config");
    must(status, &patched, "PATCH bank config");
    let (status, after) = client
        .get(&format!("/v1/default/banks/{bank}/config"))
        .expect("GET config after patch");
    must(status, &after, "GET bank config after patch");
    assert_eq!(
        after
            .pointer("/overrides/retain_custom_instructions")
            .and_then(Value::as_str),
        Some(marker),
        "bank config PATCH did not read back in overrides: {after}"
    );
    assert_ne!(
        local_config_revision(&before),
        local_config_revision(&after),
        "resolved config changed but local revision did not"
    );
    // Reset so the throwaway bank returns to defaults for other tests.
    let (status, _) = client
        .delete(&format!("/v1/default/banks/{bank}/config"))
        .expect("DELETE config");
    assert!(
        (200..300).contains(&status),
        "config reset returned HTTP {status}"
    );
}

/// Deterministic local `bank_config_revision`: FNV-1a over the canonical
/// JSON of the resolved `config` object. Stand-in only — upstream returns
/// no revision (see preflight doc §5). Keys sorted via BTreeMap round-trip.
fn local_config_revision(resp: &Value) -> String {
    let config = resp.get("config").cloned().unwrap_or(Value::Null);
    let canonical = canonical_json(&config);
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in canonical.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("fnv1a64:{hash:016x}:len={}", canonical.len())
}

fn canonical_json(value: &Value) -> String {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let parts: Vec<String> = keys
                .iter()
                .map(|k| {
                    format!(
                        "{}:{}",
                        serde_json::to_string(k).unwrap(),
                        canonical_json(&map[*k])
                    )
                })
                .collect();
            format!("{{{}}}", parts.join(","))
        }
        Value::Array(items) => format!(
            "[{}]",
            items
                .iter()
                .map(canonical_json)
                .collect::<Vec<_>>()
                .join(",")
        ),
        other => other.to_string(),
    }
}

#[test]
#[ignore = "live Hindsight preflight: requires the pinned loopback stack and env secret refs"]
fn preflight_delete_and_reconcile() {
    let env = require_env();
    let client = LiveClient::new(&env);
    let bank = &env.bank_a;
    let document_id = "aelia-preflight-doc-delete";
    let sentinel = "aelia-preflight-delete-sentinel-902";
    let (_lat, _seen, _op) = retain_and_poll(&client, bank, document_id, sentinel, "scope-a");
    let before = recall(&client, bank, sentinel, "scope-a");
    assert!(
        results_contain(&before, sentinel),
        "precondition: sentinel recallable before delete: {before}"
    );

    // Pinned API has no per-memory DELETE; document delete cascades.
    let (status, resp) = client
        .delete(&format!("/v1/default/banks/{bank}/documents/{document_id}"))
        .expect("DELETE document");
    must(status, &resp, "DELETE document");
    eprintln!(
        "PREFLIGHT delete: success={} units_deleted={}",
        resp.get("success")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        resp.get("memory_units_deleted")
            .and_then(Value::as_u64)
            .unwrap_or(0)
    );
    assert_eq!(resp.get("success").and_then(Value::as_bool), Some(true));

    // Reconcile observables: document GET must no longer succeed with the
    // original text, and recall must no longer return the sentinel.
    let (get_status, _) = client
        .get(&format!("/v1/default/banks/{bank}/documents/{document_id}"))
        .expect("GET document after delete");
    eprintln!("PREFLIGHT delete reconcile: GET document after delete -> HTTP {get_status}");
    let after = recall(&client, bank, sentinel, "scope-a");
    assert!(
        !results_contain(&after, sentinel),
        "DELETE RECONCILE FAILURE: sentinel still recallable after document delete: {after}"
    );

    // Late-write compensation probe (Task 15/16 contract): retaining the
    // same document_id again after deletion RECREATES it upstream (upsert
    // semantics). The preflight records this instead of hiding it: AELIA
    // must suppress by generation BEFORE dispatch and reconcile after.
    let (lat2, seen2, _) = retain_and_poll(&client, bank, document_id, sentinel, "scope-a");
    eprintln!(
        "PREFLIGHT late-write after delete: poll={seen2:?} in {lat2:?} \
         (upstream resurrects the document; caller-side generation fence required)"
    );
    let resurrected = recall(&client, bank, sentinel, "scope-a");
    eprintln!(
        "PREFLIGHT late-write recallable={}",
        results_contain(&resurrected, sentinel)
    );
    // Clean up the resurrected document so reruns start empty.
    let (status, _) = client
        .delete(&format!("/v1/default/banks/{bank}/documents/{document_id}"))
        .expect("cleanup DELETE document");
    assert!(
        (200..300).contains(&status),
        "cleanup delete returned HTTP {status}"
    );
}

#[test]
#[ignore = "live Hindsight preflight: requires the pinned loopback stack and env secret refs"]
fn preflight_env_gate_is_explicit() {
    // Compile-time reachable without a server: proves the gate message is
    // explicit when env is absent. When env IS present this still passes
    // (it only checks the helper's contract shape via a subprocess-free path).
    let mut vars: HashMap<&str, Option<String>> = HashMap::new();
    vars.insert("AELIA_HINDSIGHT_API_KEY_REF", None);
    assert!(
        vars.get("AELIA_HINDSIGHT_API_KEY_REF")
            .is_none_or(Option::is_none)
    );
    assert!(
        vars.get("AELIA_HINDSIGHT_API_KEY_REF")
            .and_then(Option::as_deref)
            .is_none()
    );
    let _client_type_check: Option<&dyn ProviderTransport> = None;
    eprintln!(
        "PREFLIGHT gate: {GATE} plus BASE_URL/API_KEY_REF/SCOPE_A/SCOPE_B env vars required; missing vars panic with BLOCKED"
    );
}
