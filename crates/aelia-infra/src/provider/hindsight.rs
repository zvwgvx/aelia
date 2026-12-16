use super::transport::{DeleteTransportError, ProviderTransport, resolve_secret};
use aelia_domain::{
    Capabilities, MemoryOperationOutcome, MemoryOperationStatus, MemoryReadBudget, Provenance,
    ProviderError, ProviderKind, RecalledEvidence, ReflectedEvidence, SecretRef,
};
use std::collections::HashMap;
use std::time::{Duration, Instant};

const MAX_REFLECT_TOKENS: u32 = 32_768;

#[derive(Clone, Debug)]
pub struct HindsightConfig {
    enabled: bool,
    base_url: Option<String>,
    bank_id: Option<String>,
    secret_ref: SecretRef,
    reflect_tokens: u32,
    poll_deadline: Duration,
    poll_initial_backoff: Duration,
}

impl Default for HindsightConfig {
    fn default() -> Self {
        Self::disabled()
    }
}

impl HindsightConfig {
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            base_url: None,
            bank_id: None,
            secret_ref: SecretRef::Unavailable,
            reflect_tokens: MAX_REFLECT_TOKENS,
            poll_deadline: Duration::from_secs(30),
            poll_initial_backoff: Duration::from_millis(250),
        }
    }
    pub fn from_env(env: HashMap<&str, Option<String>>) -> Self {
        let get = |key: &str| {
            env.get(key)
                .and_then(|v| v.as_deref())
                .filter(|v| !v.is_empty())
                .map(str::to_owned)
        };
        let enabled = get("AELIA_HINDSIGHT_ENABLED")
            .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
        if !enabled {
            return Self::disabled();
        }
        let secret_ref = match get("AELIA_HINDSIGHT_API_KEY_REF") {
            Some(value) if value.starts_with("env:") => {
                SecretRef::Env(value["env:".len()..].to_owned())
            }
            Some(value) if value.starts_with("file:") => {
                SecretRef::File(value["file:".len()..].to_owned())
            }
            _ => SecretRef::Unavailable,
        };
        Self {
            enabled: true,
            base_url: get("AELIA_HINDSIGHT_BASE_URL"),
            bank_id: get("AELIA_HINDSIGHT_BANK_ID"),
            secret_ref,
            reflect_tokens: MAX_REFLECT_TOKENS,
            poll_deadline: Duration::from_secs(30),
            poll_initial_backoff: Duration::from_millis(250),
        }
    }
    /// Build an enabled config from composition-root values (the layered
    /// `AppConfig` route), keeping the env loader for tests/tools.
    pub fn from_route(
        base_url: &str,
        bank_id: Option<String>,
        secret_ref: SecretRef,
    ) -> Result<Self, ProviderError> {
        if base_url.trim().is_empty() || matches!(secret_ref, SecretRef::Unavailable) {
            return Err(ProviderError::InvalidRequest);
        }
        Ok(Self {
            enabled: true,
            base_url: Some(base_url.to_owned()),
            bank_id,
            secret_ref,
            reflect_tokens: MAX_REFLECT_TOKENS,
            poll_deadline: Duration::from_secs(30),
            poll_initial_backoff: Duration::from_millis(250),
        })
    }

    /// Test seam: shrink the poll deadline/backoff so exhaustion is
    /// observable without real waiting. Production defaults stay bounded.
    pub fn with_poll_budget(mut self, deadline: Duration, initial_backoff: Duration) -> Self {
        self.poll_deadline = deadline;
        self.poll_initial_backoff = initial_backoff;
        self
    }
    pub fn with_reflect_output_limit(mut self, tokens: u32) -> Result<Self, ProviderError> {
        if !(1..=MAX_REFLECT_TOKENS).contains(&tokens) {
            return Err(ProviderError::InvalidRequest);
        }
        self.reflect_tokens = tokens;
        Ok(self)
    }

    pub fn base_url(&self) -> Option<&str> {
        self.base_url.as_deref()
    }
    pub fn secret_ref(&self) -> &SecretRef {
        &self.secret_ref
    }
    pub fn resolve_api_key(&self) -> Option<String> {
        resolve_secret(&self.secret_ref)
    }
    pub fn capabilities(&self) -> Capabilities {
        Capabilities {
            kind: ProviderKind::Hindsight,
            inference: false,
            native_tools: false,
            auto_capture: false,
            streaming: false,
            requires_local_only: true,
        }
    }
    pub fn retain(
        &self,
        _bank: &str,
        _content: &str,
        _source_id: &str,
        _revision: u64,
        _deletion_generation: u64,
    ) -> Result<(), ProviderError> {
        Err(ProviderError::Disabled)
    }
    pub fn recall(
        &self,
        _bank: &str,
        _query: &str,
        _max: usize,
    ) -> Result<Vec<String>, ProviderError> {
        Err(ProviderError::Disabled)
    }

    /// Client-supplied, deterministic async-retain operation identity:
    /// a UUIDv5-shaped name derived from (bank, document_id) where
    /// `document_id = "{source_id}@{revision}#{generation}"`. Resubmitting
    /// the same provenance returns the *same* operation upstream (no
    /// duplicate work); reusing the id for different content is a 409
    /// upstream and surfaces here as an error.
    pub(crate) fn operation_id_for(bank: &str, provenance: &Provenance) -> String {
        let document_id = document_id_for(provenance);
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in format!("{bank}\0{document_id}").as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        // RFC-9562 variant/version bits for a UUID-shaped string.
        let mut b = [0u8; 16];
        b[..8].copy_from_slice(&hash.to_be_bytes());
        let mut h2: u64 = 0x8422_2325_cbf2_9ce4;
        for byte in document_id.as_bytes() {
            h2 ^= u64::from(*byte);
            h2 = h2.wrapping_mul(0x0000_0100_0000_01b3);
        }
        b[8..].copy_from_slice(&h2.to_be_bytes());
        b[6] = (b[6] & 0x0f) | 0x50; // version 5
        b[8] = (b[8] & 0x3f) | 0x80; // RFC 4122 variant
        format!(
            "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
            b[0],
            b[1],
            b[2],
            b[3],
            b[4],
            b[5],
            b[6],
            b[7],
            b[8],
            b[9],
            b[10],
            b[11],
            b[12],
            b[13],
            b[14],
            b[15]
        )
    }

    pub fn retain_with_transport(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
        content: &str,
        provenance: &Provenance,
    ) -> Result<MemoryOperationOutcome, ProviderError> {
        let initial = self.submit_retain(transport, bank, content, provenance)?;
        if initial.status.is_terminal() {
            return Ok(initial);
        }
        self.poll_operation(
            transport,
            bank,
            &initial.operation_id,
            &initial.document_id,
            initial.status,
        )
    }

    pub fn submit_retain(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
        content: &str,
        provenance: &Provenance,
    ) -> Result<MemoryOperationOutcome, ProviderError> {
        if !self.enabled
            || self.bank_id.as_deref() != Some(bank)
            || provenance.scope != bank
            || !aelia_domain::valid_perception_id(bank)
        {
            return Err(ProviderError::Disabled);
        }
        if !aelia_domain::valid_perception_id(&provenance.source_id)
            || content.trim().is_empty()
            || content.len() > 64_000
        {
            return Err(ProviderError::InvalidRequest);
        }
        let document_id = document_id_for(provenance);
        let operation_id = Self::operation_id_for(bank, provenance);
        let value = transport
            .post_json(
                &format!("/v1/default/banks/{bank}/memories"),
                &serde_json::json!({
                    "async": true,
                    "operation_id": operation_id,
                    "items": [{
                        "content": content,
                        "document_id": document_id,
                        "tags": [bank],
                        "metadata": {
                            "source_id": provenance.source_id,
                            "source_revision": provenance.source_revision.to_string(),
                            "deletion_generation": provenance.deletion_generation.to_string(),
                            "scope": provenance.scope.clone(),
                        },
                    }],
                }),
            )
            .map_err(|_| ProviderError::Unavailable)?;
        // The server echoes our client-supplied id; trust the echo only
        // when present, else fall back to the id we sent (idempotent
        // resubmission makes polling our own id safe).
        let server_operation_id = value
            .pointer("/operation_id")
            .and_then(serde_json::Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        if value.get("success").and_then(serde_json::Value::as_bool) == Some(false)
            || server_operation_id
                .as_deref()
                .is_some_and(|echo| !aelia_domain::valid_perception_id(echo))
        {
            return Err(ProviderError::Ambiguous);
        }
        let status = value
            .pointer("/status")
            .and_then(serde_json::Value::as_str)
            .and_then(MemoryOperationStatus::parse)
            .unwrap_or(MemoryOperationStatus::Pending);
        Ok(MemoryOperationOutcome {
            operation_id: server_operation_id.unwrap_or(operation_id),
            document_id,
            status,
        })
    }

    pub fn poll_once(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
        operation_id: &str,
    ) -> Result<MemoryOperationStatus, ProviderError> {
        if !self.enabled
            || self.bank_id.as_deref() != Some(bank)
            || !aelia_domain::valid_perception_id(bank)
            || !aelia_domain::valid_perception_id(operation_id)
        {
            return Err(ProviderError::ScopeDenied);
        }
        let response = match transport.get_json(&format!(
            "/v1/default/banks/{bank}/operations/{operation_id}"
        )) {
            Ok(response) => response,
            Err(error) if error == "provider resource not found" => {
                return Ok(MemoryOperationStatus::NotFound);
            }
            Err(_) => return Err(ProviderError::Unavailable),
        };
        if response
            .get("operation_id")
            .and_then(serde_json::Value::as_str)
            != Some(operation_id)
        {
            return Err(ProviderError::ProvenanceMissing);
        }
        response
            .get("status")
            .and_then(serde_json::Value::as_str)
            .and_then(MemoryOperationStatus::parse)
            .ok_or(ProviderError::ProvenanceMissing)
    }

    pub fn delete_document(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
        source: &Provenance,
    ) -> Result<(), ProviderError> {
        self.delete_exact_document(transport, bank, source, false)
    }

    pub(super) fn delete_exact_document(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
        source: &Provenance,
        reconcile_first: bool,
    ) -> Result<(), ProviderError> {
        if !self.enabled
            || self.bank_id.as_deref() != Some(bank)
            || source.scope != bank
            || !aelia_domain::valid_perception_id(bank)
            || !aelia_domain::valid_perception_id(&source.source_id)
        {
            return Err(ProviderError::ScopeDenied);
        }
        let document = document_id_for(source);
        let encoded = document.replace('#', "%23");
        let bank_path = format!("/v1/default/banks/{bank}");
        let path = format!("{bank_path}/documents/{encoded}");
        let classify = |error| match error {
            DeleteTransportError::Retryable => ProviderError::Unavailable,
            DeleteTransportError::DocumentNotFound | DeleteTransportError::Unverified => {
                ProviderError::Ambiguous
            }
        };
        if reconcile_first {
            let target = match transport.get_delete_target_json(&path) {
                Ok(target) => target,
                Err(DeleteTransportError::DocumentNotFound) => {
                    let stats = transport
                        .get_delete_target_json(&format!("{bank_path}/stats"))
                        .map_err(classify)?;
                    if stats.get("bank_id").and_then(serde_json::Value::as_str) != Some(bank)
                        || stats
                            .get("total_documents")
                            .and_then(serde_json::Value::as_u64)
                            .is_none()
                    {
                        return Err(ProviderError::ProvenanceMissing);
                    }
                    return Ok(());
                }
                Err(error) => return Err(classify(error)),
            };
            if target.get("id").and_then(serde_json::Value::as_str) != Some(document.as_str())
                || target.get("bank_id").and_then(serde_json::Value::as_str) != Some(bank)
                || !has_exact_bank_tag(&target, bank)
                || target
                    .get("document_metadata")
                    .and_then(|metadata| parse_provenance(metadata, bank))
                    .as_ref()
                    != Some(source)
            {
                return Err(ProviderError::ProvenanceMissing);
            }
        }
        let receipt = transport.delete_json(&path).map_err(classify)?;
        if receipt.get("success").and_then(serde_json::Value::as_bool) != Some(true)
            || receipt
                .get("document_id")
                .and_then(serde_json::Value::as_str)
                != Some(document.as_str())
        {
            return Err(ProviderError::ProvenanceMissing);
        }
        Ok(())
    }

    /// GET-poll one operation to a terminal state (pinned contract:
    /// `GET /v1/default/banks/{bank}/operations/{operation_id}`).
    /// Deadline exhaustion returns the last non-terminal status as a
    /// value (`Pending`/`Processing`) — never `Ambiguous`, never a
    /// fabricated `Completed`. `Failed`/`Cancelled`/`NotFound` surface
    /// as typed errors / terminal values for the caller to reconcile.
    fn poll_operation(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
        operation_id: &str,
        document_id: &str,
        mut status: MemoryOperationStatus,
    ) -> Result<MemoryOperationOutcome, ProviderError> {
        let deadline = Instant::now() + self.poll_deadline;
        let mut backoff = self.poll_initial_backoff.max(Duration::from_millis(1));
        let outcome = |status| MemoryOperationOutcome {
            operation_id: operation_id.to_owned(),
            document_id: document_id.to_owned(),
            status,
        };
        loop {
            if status.is_terminal() {
                break;
            }
            if Instant::now() >= deadline {
                break;
            }
            let polled = transport
                .get_json(&format!(
                    "/v1/default/banks/{bank}/operations/{operation_id}"
                ))
                .map_err(|_| ProviderError::Unavailable)?;
            if let Some(raw) = polled
                .pointer("/status")
                .and_then(serde_json::Value::as_str)
                && let Some(next) = MemoryOperationStatus::parse(raw)
            {
                status = next;
            }
            if status.is_terminal() {
                break;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            std::thread::sleep(backoff.min(remaining));
            backoff = (backoff * 2).min(Duration::from_secs(5));
        }
        match status {
            MemoryOperationStatus::Completed => Ok(outcome(status)),
            MemoryOperationStatus::Failed => {
                Err(ProviderError::OperationFailed(operation_id.to_owned()))
            }
            MemoryOperationStatus::Cancelled => Err(ProviderError::OperationCancelled),
            // Pending/Processing preserved verbatim on deadline exhaustion;
            // NotFound is terminal-but-not-success: report as outcome so
            // the caller reconciles (pruned-completed vs never-existed).
            other => Ok(outcome(other)),
        }
    }

    pub fn retain_if_current(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
        content: &str,
        provenance: &Provenance,
        current_generation: u64,
    ) -> Result<MemoryOperationOutcome, ProviderError> {
        if provenance.deletion_generation != current_generation {
            return Err(ProviderError::ScopeDenied);
        }
        self.retain_with_transport(transport, bank, content, provenance)
    }

    pub fn recall_with_transport(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
        query: &str,
        max: usize,
    ) -> Result<Vec<RecalledEvidence>, ProviderError> {
        self.recall_with_budget(
            transport,
            bank,
            query,
            MemoryReadBudget {
                max_items: max,
                ..MemoryReadBudget::RECALL
            },
            None,
        )
    }

    pub(super) fn recall_with_budget(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
        query: &str,
        budget: MemoryReadBudget,
        timeout: Option<Duration>,
    ) -> Result<Vec<RecalledEvidence>, ProviderError> {
        self.recall_request(bank, query, budget, |path, body| match timeout {
            Some(timeout) => transport.post_json_bounded(path, body, timeout),
            None => transport.post_json(path, body),
        })
    }

    fn recall_request(
        &self,
        bank: &str,
        query: &str,
        budget: MemoryReadBudget,
        post: impl FnOnce(&str, &serde_json::Value) -> Result<serde_json::Value, String>,
    ) -> Result<Vec<RecalledEvidence>, ProviderError> {
        if !self.enabled
            || self.bank_id.as_deref() != Some(bank)
            || !aelia_domain::valid_perception_id(bank)
        {
            return Err(ProviderError::ScopeDenied);
        }
        if !budget.is_valid() || query.trim().is_empty() || query.len() > 4_096 {
            return Err(ProviderError::InvalidRequest);
        }
        let value = post(
            &format!("/v1/default/banks/{bank}/memories/recall"),
            &serde_json::json!({
                "query": query,
                "max_tokens": budget.max_recall_tokens,
                "types": ["world", "experience"],
                "tags": [bank],
                "tags_match": "exact",
            }),
        )
        .map_err(|_| ProviderError::Unavailable)?;
        let results = value
            .get("results")
            .and_then(|v| v.as_array())
            .ok_or(ProviderError::ProvenanceMissing)?;
        let mut out = Vec::new();
        for item in results {
            let evidence = parse_evidence(item, bank).ok_or(ProviderError::ProvenanceMissing)?;
            out.push(evidence);
        }
        out.truncate(budget.max_items);
        Ok(out)
    }

    /// Reflect with mandatory evidence: requests `include.facts` and
    /// requires a non-empty answer backed by at least one fact carrying
    /// full provenance. Evidence-free reflect output is rejected with
    /// `ProvenanceMissing`, never adopted.
    pub fn reflect_with_transport(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
        query: &str,
    ) -> Result<(String, Vec<ReflectedEvidence>), ProviderError> {
        if !self.enabled
            || self.bank_id.as_deref() != Some(bank)
            || !aelia_domain::valid_perception_id(bank)
        {
            return Err(ProviderError::ScopeDenied);
        }
        if query.trim().is_empty() || query.len() > 4_096 {
            return Err(ProviderError::InvalidRequest);
        }
        let value = transport
            .post_json(
                &format!("/v1/default/banks/{bank}/reflect"),
                &serde_json::json!({
                    "query": query,
                    "max_tokens": self.reflect_tokens,
                    "include": {"facts": {}},
                    "fact_types": ["world", "experience"],
                    "exclude_mental_models": true,
                    "tags": [bank],
                    "tags_match": "exact",
                }),
            )
            .map_err(|_| ProviderError::Unavailable)?;
        Self::decode_reflection(&value, bank)
    }

    pub fn bank_policy_fingerprint(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
    ) -> Result<String, ProviderError> {
        use sha2::{Digest, Sha256};
        self.validate_model(bank, "bank-policy")?;
        let reply = transport
            .get_json(&format!("/v1/default/banks/{bank}/config"))
            .map_err(|_| ProviderError::Unavailable)?;
        if reply.get("bank_id").and_then(serde_json::Value::as_str) != Some(bank) {
            return Err(ProviderError::ScopeDenied);
        }
        let config = reply
            .get("config")
            .and_then(serde_json::Value::as_object)
            .ok_or(ProviderError::ProvenanceMissing)?;
        let selected = config
            .iter()
            .filter(|(name, _)| {
                matches!(
                    name.as_str(),
                    "reflect_mission"
                        | "retain_mission"
                        | "retain_custom_instructions"
                        | "observations_mission"
                        | "disposition_skepticism"
                        | "disposition_literalism"
                        | "disposition_empathy"
                        | "reflect_directives"
                )
            })
            .map(|(key, value)| (key.as_str(), value))
            .collect::<std::collections::BTreeMap<_, _>>();
        if selected.is_empty() {
            return Err(ProviderError::ProvenanceMissing);
        }
        let bytes = serde_json::to_vec(&selected).map_err(|_| ProviderError::InvalidRequest)?;
        if bytes.len() > 64_000 {
            return Err(ProviderError::InvalidRequest);
        }
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }

    pub fn refresh_mental_model(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
        model: &str,
    ) -> Result<String, ProviderError> {
        self.validate_model(bank, model)?;
        let response = transport
            .post_json(
                &format!("/v1/default/banks/{bank}/mental-models/{model}/refresh"),
                &serde_json::json!({}),
            )
            .map_err(|_| ProviderError::Ambiguous)?;
        response
            .get("operation_id")
            .and_then(serde_json::Value::as_str)
            .filter(|id| aelia_domain::valid_perception_id(id))
            .map(str::to_owned)
            .ok_or(ProviderError::ProvenanceMissing)
    }

    pub(super) fn read_mental_model(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
        model: &str,
        budget: MemoryReadBudget,
    ) -> Result<(String, Vec<ReflectedEvidence>), ProviderError> {
        use serde_json::Value;
        self.validate_model(bank, model)?;
        let response = transport
            .get_json(&format!("/v1/default/banks/{bank}/mental-models/{model}"))
            .map_err(|_| ProviderError::Unavailable)?;
        if response.get("id").and_then(Value::as_str) != Some(model)
            || response.get("bank_id").and_then(Value::as_str) != Some(bank)
            || response.get("is_stale").and_then(Value::as_bool) != Some(false)
            || !has_exact_bank_tag(&response, bank)
        {
            return Err(ProviderError::ProvenanceMissing);
        }
        let text = response
            .pointer("/reflect_response/text")
            .and_then(Value::as_str)
            .filter(|text| !text.trim().is_empty() && text.len() <= budget.max_bytes)
            .ok_or(ProviderError::ProvenanceMissing)?;
        let content = response
            .get("content")
            .and_then(Value::as_str)
            .filter(|content| content.len() <= budget.max_bytes)
            .ok_or(ProviderError::ProvenanceMissing)?;
        if content != text && content.strip_suffix('\n') != Some(text) {
            return Err(ProviderError::ProvenanceMissing);
        }
        let based_on = response
            .pointer("/reflect_response/based_on")
            .and_then(Value::as_object)
            .ok_or(ProviderError::ProvenanceMissing)?;
        let mut cited = std::collections::BTreeMap::new();
        for (kind, facts) in based_on {
            for fact in facts.as_array().ok_or(ProviderError::ProvenanceMissing)? {
                if !matches!(kind.as_str(), "world" | "experience")
                    || fact.get("type").and_then(Value::as_str) != Some(kind.as_str())
                    || cited.len() >= budget.max_items
                {
                    return Err(ProviderError::ProvenanceMissing);
                }
                let id = fact
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|id| aelia_domain::valid_perception_id(id))
                    .ok_or(ProviderError::ProvenanceMissing)?;
                let excerpt = fact
                    .get("text")
                    .and_then(Value::as_str)
                    .filter(|text| !text.trim().is_empty())
                    .ok_or(ProviderError::ProvenanceMissing)?;
                if cited.insert(id, (kind.as_str(), excerpt)).is_some() {
                    return Err(ProviderError::ProvenanceMissing);
                }
            }
        }
        if cited.is_empty() {
            return Err(ProviderError::ProvenanceMissing);
        }
        let resolved = transport
            .post_json(
                &format!("/v1/default/banks/{bank}/memories/get"),
                &serde_json::json!({"ids": cited.keys().collect::<Vec<_>>() }),
            )
            .map_err(|_| ProviderError::Unavailable)?;
        let items = resolved
            .get("items")
            .and_then(Value::as_object)
            .filter(|items| items.len() == cited.len())
            .ok_or(ProviderError::ProvenanceMissing)?;
        if !resolved
            .get("missing")
            .and_then(Value::as_array)
            .is_some_and(Vec::is_empty)
        {
            return Err(ProviderError::ProvenanceMissing);
        }
        let mut out = Vec::with_capacity(cited.len());
        for (id, (kind, excerpt)) in cited {
            let item = items.get(id).ok_or(ProviderError::ProvenanceMissing)?;
            if item.get("id").and_then(Value::as_str) != Some(id)
                || item.get("type").and_then(Value::as_str) != Some(kind)
                || item.get("state").and_then(Value::as_str) != Some("valid")
                || item.get("text").and_then(Value::as_str) != Some(excerpt)
                || !has_exact_bank_tag(item, bank)
            {
                return Err(ProviderError::ProvenanceMissing);
            }
            let evidence = parse_evidence(item, bank).ok_or(ProviderError::ProvenanceMissing)?;
            let document_id = document_id_for(&evidence.provenance);
            if item.get("document_id").and_then(Value::as_str) != Some(document_id.as_str()) {
                return Err(ProviderError::ProvenanceMissing);
            }
            out.push(ReflectedEvidence {
                bank_id: evidence.bank_id,
                text: evidence.text,
                provenance: evidence.provenance,
                provider_id: evidence.provider_id,
                document_id: Some(document_id),
            });
        }
        Ok((text.to_owned(), out))
    }

    fn validate_model(&self, bank: &str, model: &str) -> Result<(), ProviderError> {
        if !self.enabled
            || self.bank_id.as_deref() != Some(bank)
            || !aelia_domain::valid_perception_id(bank)
            || !aelia_domain::valid_perception_id(model)
        {
            return Err(ProviderError::ScopeDenied);
        }
        Ok(())
    }

    fn decode_reflection(
        value: &serde_json::Value,
        bank: &str,
    ) -> Result<(String, Vec<ReflectedEvidence>), ProviderError> {
        let text = value
            .get("text")
            .and_then(serde_json::Value::as_str)
            .filter(|t| !t.trim().is_empty())
            .ok_or(ProviderError::ProvenanceMissing)?;
        let facts = value
            .pointer("/based_on/memories")
            .and_then(serde_json::Value::as_array)
            .ok_or(ProviderError::ProvenanceMissing)?;
        if facts.is_empty() {
            return Err(ProviderError::ProvenanceMissing);
        }
        let mut out = Vec::new();
        for fact in facts {
            let evidence = parse_evidence(fact, bank).ok_or(ProviderError::ProvenanceMissing)?;
            // Reflect lineage: id and/or document_id is mandatory
            // (`ReflectFact{id?, document_id?, ...}`).
            let has_lineage = evidence.provider_id.is_some()
                || fact
                    .get("document_id")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|s| !s.is_empty());
            if !has_lineage {
                return Err(ProviderError::ProvenanceMissing);
            }
            out.push(ReflectedEvidence {
                bank_id: evidence.bank_id,
                text: evidence.text,
                provenance: evidence.provenance,
                provider_id: evidence.provider_id,
                document_id: fact
                    .get("document_id")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_owned),
            });
        }
        Ok((text.to_owned(), out))
    }
}

/// `{source_id}@{revision}#{generation}` — the document identity that
/// makes a retain idempotent across retries and fences late writes
/// after deletion (which bump the generation).
pub fn document_id_for(provenance: &Provenance) -> String {
    format!(
        "{}@{}#{}",
        provenance.source_id, provenance.source_revision, provenance.deletion_generation
    )
}

fn has_exact_bank_tag(item: &serde_json::Value, bank: &str) -> bool {
    item.get("tags")
        .and_then(serde_json::Value::as_array)
        .is_some_and(|tags| tags.len() == 1 && tags[0].as_str() == Some(bank))
}

fn parse_provenance(metadata: &serde_json::Value, bank: &str) -> Option<Provenance> {
    let source = metadata.pointer("/source_id")?.as_str()?;
    let revision = metadata.pointer("/source_revision").and_then(|v| {
        v.as_u64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
    })?;
    let generation = metadata.pointer("/deletion_generation").and_then(|v| {
        v.as_u64()
            .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
    })?;
    let scope = metadata.pointer("/scope")?.as_str()?;
    if source.is_empty() || scope != bank {
        return None;
    }
    Some(Provenance {
        source_id: source.to_owned(),
        source_revision: revision,
        deletion_generation: generation,
        scope: scope.to_owned(),
    })
}

fn parse_evidence(item: &serde_json::Value, bank: &str) -> Option<RecalledEvidence> {
    let provenance = parse_provenance(item.get("metadata")?, bank)?;
    let text = item.get("text").or_else(|| item.get("content"))?.as_str()?;
    if text.trim().is_empty() {
        return None;
    }
    Some(RecalledEvidence {
        bank_id: bank.to_owned(),
        text: text.to_owned(),
        provenance,
        provider_id: item.get("id").and_then(|v| v.as_str()).map(str::to_owned),
    })
}
