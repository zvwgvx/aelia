use super::transport::{ProviderTransport, resolve_secret};
use aelia_domain::{
    Capabilities, MemoryOperationOutcome, MemoryOperationStatus, Provenance, ProviderError,
    ProviderKind, RecalledEvidence, ReflectedEvidence, SecretRef,
};
use std::collections::HashMap;
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct HindsightConfig {
    enabled: bool,
    base_url: Option<String>,
    bank_id: Option<String>,
    secret_ref: SecretRef,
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
            poll_deadline: Duration::from_secs(30),
            poll_initial_backoff: Duration::from_millis(250),
        }
    }
    /// Test seam: shrink the poll deadline/backoff so exhaustion is
    /// observable without real waiting. Production defaults stay bounded.
    pub fn with_poll_budget(mut self, deadline: Duration, initial_backoff: Duration) -> Self {
        self.poll_deadline = deadline;
        self.poll_initial_backoff = initial_backoff;
        self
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
    fn operation_id_for(bank: &str, provenance: &Provenance) -> String {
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
        if !self.enabled || self.bank_id.as_deref() != Some(bank) || provenance.scope != bank {
            return Err(ProviderError::Disabled);
        }
        if provenance.source_id.trim().is_empty() || content.trim().is_empty() {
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
        let operation_id = server_operation_id.unwrap_or(operation_id);
        // `RetainResponse` carries no `status` field upstream; tolerate a
        // synchronous-completion hint when a fake/older server sends one,
        // otherwise poll by GET.
        let initial = value
            .pointer("/status")
            .and_then(serde_json::Value::as_str)
            .and_then(MemoryOperationStatus::parse);
        if initial == Some(MemoryOperationStatus::Completed) {
            return Ok(MemoryOperationOutcome {
                operation_id,
                document_id,
                status: MemoryOperationStatus::Completed,
            });
        }
        self.poll_operation(
            transport,
            bank,
            &operation_id,
            &document_id,
            initial.unwrap_or(MemoryOperationStatus::Pending),
        )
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
        if !self.enabled || self.bank_id.as_deref() != Some(bank) || max == 0 || max > 64 {
            return Err(ProviderError::ScopeDenied);
        }
        if query.trim().is_empty() {
            return Err(ProviderError::InvalidRequest);
        }
        let value = transport
            .post_json(
                &format!("/v1/default/banks/{bank}/memories/recall"),
                &serde_json::json!({
                    "query": query,
                    "max_tokens": 512,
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
        if out.len() > max {
            out.truncate(max);
        }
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
        if !self.enabled || self.bank_id.as_deref() != Some(bank) {
            return Err(ProviderError::ScopeDenied);
        }
        if query.trim().is_empty() {
            return Err(ProviderError::InvalidRequest);
        }
        let value = transport
            .post_json(
                &format!("/v1/default/banks/{bank}/reflect"),
                &serde_json::json!({
                    "query": query,
                    "include": {"facts": {}},
                    "tags": [bank],
                    "tags_match": "exact",
                }),
            )
            .map_err(|_| ProviderError::Unavailable)?;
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

fn parse_evidence(item: &serde_json::Value, bank: &str) -> Option<RecalledEvidence> {
    let metadata = item.get("metadata")?;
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
    let text = item.get("text").or_else(|| item.get("content"))?.as_str()?;
    if source.is_empty() || text.trim().is_empty() || scope != bank {
        return None;
    }
    Some(RecalledEvidence {
        bank_id: bank.to_owned(),
        text: text.to_owned(),
        provenance: Provenance {
            source_id: source.to_owned(),
            source_revision: revision,
            deletion_generation: generation,
            scope: scope.to_owned(),
        },
        provider_id: item.get("id").and_then(|v| v.as_str()).map(str::to_owned),
    })
}
