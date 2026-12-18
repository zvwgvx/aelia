use crate::transport::{HttpTransport, ProviderTransport, resolve_secret};
use aelia_domain::{
    Capabilities, InferenceRoute, ProviderError, ProviderKind, ProviderRequest, ProviderResult,
    SecretRef,
};
use std::collections::HashMap;

#[derive(Clone, Debug)]
pub struct DsharnessConfig {
    enabled: bool,
    route: Option<InferenceRoute>,
}

impl DsharnessConfig {
    pub fn disabled() -> Self {
        Self {
            enabled: false,
            route: None,
        }
    }
    pub fn from_env(env: HashMap<&str, Option<String>>) -> Self {
        let get = |key: &str| {
            env.get(key)
                .and_then(|v| v.as_deref())
                .filter(|v| !v.is_empty())
                .map(str::to_owned)
        };
        let enabled = get("AELIA_DSHARNESS_ENABLED")
            .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
        let Some(base_url) = get("AELIA_DSHARNESS_BASE_URL") else {
            return Self {
                enabled,
                route: None,
            };
        };
        let Some(model) = get("AELIA_DSHARNESS_MODEL") else {
            return Self {
                enabled,
                route: None,
            };
        };
        let secret_ref = match get("AELIA_DSHARNESS_API_KEY_REF") {
            Some(value) if value.starts_with("env:") => {
                SecretRef::Env(value["env:".len()..].to_owned())
            }
            Some(value) if value.starts_with("file:") => {
                SecretRef::File(value["file:".len()..].to_owned())
            }
            _ => SecretRef::Unavailable,
        };
        if !enabled || matches!(secret_ref, SecretRef::Unavailable) {
            return Self {
                enabled: false,
                route: None,
            };
        }
        Self {
            enabled: true,
            route: Some(InferenceRoute {
                base_url,
                model,
                secret_ref,
                max_output_tokens: 256,
            }),
        }
    }
    pub fn is_disabled(&self) -> bool {
        !self.enabled || self.route.is_none()
    }
    pub fn inference_route(&self) -> Option<&InferenceRoute> {
        self.route.as_ref()
    }
    /// Test-only explicit enable seam; configuration code remains disabled by
    /// default and never reads a plaintext key from this repository.
    pub fn enable_for_test(
        &mut self,
        base_url: String,
        model: String,
        secret_ref: SecretRef,
        _transport: &dyn ProviderTransport,
    ) {
        self.enabled = true;
        self.route = Some(InferenceRoute {
            base_url,
            model,
            secret_ref,
            max_output_tokens: 256,
        });
    }
    pub fn capabilities(&self) -> Capabilities {
        Capabilities {
            kind: ProviderKind::Dsharness,
            inference: self.route.is_some(),
            // Never claim native tools are disabled here: this is the
            // inference-route adapter, and no profile patch has been
            // boot-verified to empty the advertised tool list (R1). The
            // field means "native tools provably off/mediated" — false.
            native_tools: false,
            auto_capture: false,
            streaming: false,
            requires_local_only: false,
        }
    }
    pub fn execute(&self, request: ProviderRequest) -> Result<ProviderResult, ProviderError> {
        self.execute_with_transport(&request, &NoTransport)
    }
    pub fn execute_tool(&self, _request: ProviderRequest) -> Result<ProviderResult, ProviderError> {
        Err(ProviderError::ToolForbidden)
    }
    pub fn execute_with_transport(
        &self,
        request: &ProviderRequest,
        transport: &dyn ProviderTransport,
    ) -> Result<ProviderResult, ProviderError> {
        self.execute_inner(request, transport)
    }
    fn execute_inner(
        &self,
        request: &ProviderRequest,
        transport: &dyn ProviderTransport,
    ) -> Result<ProviderResult, ProviderError> {
        let route = self.route.as_ref().ok_or(ProviderError::Disabled)?;
        if request.attempt.fence == 0
            || request.text.trim().is_empty()
            || request.max_output_tokens == 0
        {
            return Err(ProviderError::InvalidRequest);
        }
        if request.max_output_tokens < 256 {
            // The evaluated reasoning model returned no content at tiny budgets.
            return Err(ProviderError::InvalidRequest);
        }
        let body = serde_json::json!({
            "model": route.model,
            "messages": [{"role": "user", "content": request.text}],
            "temperature": 0,
            "max_tokens": request.max_output_tokens,
        });
        let value = transport
            .post_json("/v1/chat/completions", &body)
            .map_err(|_| ProviderError::Unavailable)?;
        let choices = value
            .get("choices")
            .and_then(|v| v.as_array())
            .ok_or(ProviderError::Unavailable)?;
        let first = choices.first().ok_or(ProviderError::Ambiguous)?;
        let message = first.get("message").ok_or(ProviderError::Ambiguous)?;
        let content = message.get("content").and_then(|v| v.as_str());
        let finish = first
            .get("finish_reason")
            .and_then(|v| v.as_str())
            .map(str::to_owned);
        if finish.as_deref() == Some("length") {
            return Err(ProviderError::Ambiguous);
        }
        let usage = value
            .get("usage")
            .and_then(|v| v.get("total_tokens"))
            .and_then(|v| v.as_u64());
        Ok(ProviderResult {
            attempt: request.attempt,
            text: content.filter(|s| !s.trim().is_empty()).map(str::to_owned),
            finish_reason: finish,
            usage_tokens: usage,
            uncertain: content.is_none(),
        })
    }
}

struct NoTransport;
impl ProviderTransport for NoTransport {
    fn post_json(
        &self,
        _path: &str,
        _body: &serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        Err("no transport configured".into())
    }
    fn get_json(&self, _path: &str) -> Result<serde_json::Value, String> {
        Err("no transport configured".into())
    }
}

pub fn http_from_config(config: &DsharnessConfig) -> Result<HttpTransport, ProviderError> {
    let route = config.inference_route().ok_or(ProviderError::Disabled)?;
    let key = resolve_secret(&route.secret_ref).ok_or(ProviderError::Unavailable)?;
    HttpTransport::new(route.base_url.clone(), key)
}
