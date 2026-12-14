use super::transport::{ProviderTransport, resolve_secret};
use aelia_domain::{
    Capabilities, MemoryOperationStatus, Provenance, ProviderError, ProviderKind, RecalledEvidence,
    SecretRef,
};
use std::collections::HashMap;

#[derive(Clone, Debug)]
pub struct HindsightConfig {
    enabled: bool,
    base_url: Option<String>,
    bank_id: Option<String>,
    secret_ref: SecretRef,
}

impl HindsightConfig {
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            base_url: None,
            bank_id: None,
            secret_ref: SecretRef::Unavailable,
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
        }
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
    pub fn retain_with_transport(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
        content: &str,
        provenance: &Provenance,
    ) -> Result<MemoryOperationStatus, ProviderError> {
        if !self.enabled || self.bank_id.as_deref() != Some(bank) || provenance.scope != bank {
            return Err(ProviderError::Disabled);
        }
        let value = transport
            .post_json(
                &format!("/v1/default/banks/{bank}/memories"),
                &serde_json::json!({
                    "async": true,
                    "items": [{
                        "content": content,
                        "document_id": provenance.source_id,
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
        let operation_id = value
            .pointer("/operation_id")
            .and_then(serde_json::Value::as_str)
            .ok_or(ProviderError::Ambiguous)?;
        let mut status = value
            .pointer("/status")
            .and_then(serde_json::Value::as_str)
            .and_then(MemoryOperationStatus::parse)
            .unwrap_or(MemoryOperationStatus::Pending);
        if status == MemoryOperationStatus::Completed {
            return Ok(status);
        }
        for _ in 0..16 {
            let polled = transport
                .post_json(
                    &format!("/v1/default/banks/{bank}/operations/{operation_id}"),
                    &serde_json::json!({}),
                )
                .map_err(|_| ProviderError::Unavailable)?;
            if let Some(value) = polled
                .pointer("/status")
                .and_then(serde_json::Value::as_str)
                && let Some(next) = MemoryOperationStatus::parse(value)
            {
                status = next;
            }
            if status.is_terminal() {
                break;
            }
        }
        if status == MemoryOperationStatus::Completed {
            Ok(status)
        } else {
            Err(ProviderError::Ambiguous)
        }
    }
    pub fn retain_if_current(
        &self,
        transport: &dyn ProviderTransport,
        bank: &str,
        content: &str,
        provenance: &Provenance,
        current_generation: u64,
    ) -> Result<MemoryOperationStatus, ProviderError> {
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
            let metadata = item
                .get("metadata")
                .ok_or(ProviderError::ProvenanceMissing)?;
            let source = metadata
                .pointer("/source_id")
                .and_then(|v| v.as_str())
                .ok_or(ProviderError::ProvenanceMissing)?;
            let revision = metadata
                .pointer("/source_revision")
                .and_then(|v| {
                    v.as_u64()
                        .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
                })
                .ok_or(ProviderError::ProvenanceMissing)?;
            let generation = metadata
                .pointer("/deletion_generation")
                .and_then(|v| {
                    v.as_u64()
                        .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
                })
                .ok_or(ProviderError::ProvenanceMissing)?;
            let scope = metadata
                .pointer("/scope")
                .and_then(|v| v.as_str())
                .ok_or(ProviderError::ProvenanceMissing)?;
            let text = item
                .get("text")
                .or_else(|| item.get("content"))
                .and_then(|v| v.as_str())
                .ok_or(ProviderError::ProvenanceMissing)?;
            if source.is_empty() || text.trim().is_empty() || scope != bank {
                return Err(ProviderError::ProvenanceMissing);
            }
            out.push(RecalledEvidence {
                bank_id: bank.to_owned(),
                text: text.to_owned(),
                provenance: Provenance {
                    source_id: source.to_owned(),
                    source_revision: revision,
                    deletion_generation: generation,
                    scope: scope.to_owned(),
                },
                provider_id: item.get("id").and_then(|v| v.as_str()).map(str::to_owned),
            });
        }
        Ok(out)
    }
}
