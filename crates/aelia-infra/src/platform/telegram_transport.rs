use reqwest::blocking::Client;
use serde_json::{Value, json};
use std::io::Read;
use std::time::Duration;

const MAX_RESPONSE_BYTES: u64 = 2 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum TransportError {
    Disabled,
    InvalidPlatform,
    InvalidEndpoint,
    InvalidCredential,
    InvalidRequest,
    Network,
    Http,
    ResponseTooLarge,
    InvalidResponse,
    Api,
    WebhookConfigured,
    PollerConflict,
    RateLimited { retry_after_seconds: Option<u64> },
}

pub struct TelegramTransport {
    client: Client,
    endpoint: String,
    token: String,
    rate_limit_until: std::sync::Mutex<Option<std::time::Instant>>,
}

impl TelegramTransport {
    pub fn from_config(config: &aelia_domain::PlatformConfig) -> Result<Self, TransportError> {
        if config.platform != aelia_domain::Platform::TelegramBot {
            return Err(TransportError::InvalidPlatform);
        }
        if !config.enabled {
            return Err(TransportError::Disabled);
        }
        let token = crate::provider::transport::resolve_secret(&config.secret_ref)
            .ok_or(TransportError::InvalidCredential)?;
        Self::new(&token)
    }

    pub fn new(token: &str) -> Result<Self, TransportError> {
        Self::build("https://api.telegram.org", token)
    }

    pub fn for_loopback_fixture(endpoint: &str, token: &str) -> Result<Self, TransportError> {
        let url = reqwest::Url::parse(endpoint).map_err(|_| TransportError::InvalidEndpoint)?;
        let loopback = url
            .host_str()
            .and_then(|host| host.parse::<std::net::IpAddr>().ok())
            .is_some_and(|ip| ip.is_loopback());
        if url.scheme() != "http"
            || !loopback
            || url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(TransportError::InvalidEndpoint);
        }
        Self::build(endpoint.trim_end_matches('/'), token)
    }

    fn build(endpoint: &str, token: &str) -> Result<Self, TransportError> {
        if token.is_empty()
            || token.len() > 256
            || !token
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b':' | b'_' | b'-'))
        {
            return Err(TransportError::InvalidCredential);
        }
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(65))
            .build()
            .map_err(|_| TransportError::Network)?;
        Ok(Self {
            client,
            endpoint: endpoint.to_owned(),
            token: token.to_owned(),
            rate_limit_until: std::sync::Mutex::new(None),
        })
    }

    pub fn bot_id(&self) -> Result<i64, TransportError> {
        let result = self.call("getMe", &json!({}))?;
        if result.get("is_bot").and_then(Value::as_bool) != Some(true) {
            return Err(TransportError::InvalidCredential);
        }
        result
            .get("id")
            .and_then(Value::as_i64)
            .filter(|id| *id > 0)
            .ok_or(TransportError::InvalidResponse)
    }

    pub fn verify_polling(&self) -> Result<(), TransportError> {
        let result = self.call("getWebhookInfo", &json!({}))?;
        match result.get("url").and_then(Value::as_str) {
            Some("") => Ok(()),
            Some(_) => Err(TransportError::WebhookConfigured),
            None => Err(TransportError::InvalidResponse),
        }
    }

    pub fn get_updates(
        &self,
        offset: Option<i64>,
        timeout_seconds: u8,
    ) -> Result<Vec<Value>, TransportError> {
        if offset.is_some_and(|value| value <= 0) || timeout_seconds > 50 {
            return Err(TransportError::InvalidRequest);
        }
        let mut body = json!({"timeout": timeout_seconds, "limit": 100, "allowed_updates": ["message", "edited_message"]});
        if let Some(offset) = offset {
            body["offset"] = json!(offset);
        }
        let Value::Array(updates) = self.call("getUpdates", &body)? else {
            return Err(TransportError::InvalidResponse);
        };
        if updates.len() > 100 || updates.iter().any(|update| !update.is_object()) {
            return Err(TransportError::InvalidResponse);
        }
        Ok(updates)
    }

    fn call(&self, method: &str, body: &Value) -> Result<Value, TransportError> {
        let mut until = self
            .rate_limit_until
            .lock()
            .map_err(|_| TransportError::Network)?;
        if let Some(remaining) =
            until.and_then(|time| time.checked_duration_since(std::time::Instant::now()))
        {
            return Err(TransportError::RateLimited {
                retry_after_seconds: Some(remaining.as_secs().saturating_add(1)),
            });
        }
        let result = self.request(method, body).and_then(|(status, mut value)| {
            api_result(status, &value)?;
            value
                .get_mut("result")
                .map(Value::take)
                .ok_or(TransportError::InvalidResponse)
        });
        if let Err(TransportError::RateLimited {
            retry_after_seconds,
        }) = &result
        {
            *until = Some(
                std::time::Instant::now()
                    .checked_add(Duration::from_secs(retry_after_seconds.unwrap_or(1)))
                    .unwrap_or_else(|| {
                        std::time::Instant::now() + Duration::from_secs(24 * 60 * 60)
                    }),
            );
        }
        result
    }

    fn request(
        &self,
        method: &str,
        body: &Value,
    ) -> Result<(reqwest::StatusCode, Value), TransportError> {
        let url = format!("{}/bot{}/{method}", self.endpoint, self.token);
        let response = self
            .client
            .post(url)
            .json(body)
            .send()
            .map_err(|_| TransportError::Network)?;
        let status = response.status();
        if status.as_u16() == 409 {
            return Err(TransportError::PollerConflict);
        }
        if !status.is_success() && status.as_u16() != 429 {
            return Err(TransportError::Http);
        }
        let mut bytes = Vec::new();
        response
            .take(MAX_RESPONSE_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| TransportError::Network)?;
        if bytes.len() as u64 > MAX_RESPONSE_BYTES {
            return Err(TransportError::ResponseTooLarge);
        }
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| {
            if status.as_u16() == 429 {
                TransportError::RateLimited {
                    retry_after_seconds: None,
                }
            } else {
                TransportError::InvalidResponse
            }
        })?;
        Ok((status, value))
    }
}

pub struct TelegramReplySender {
    account: String,
    transport: TelegramTransport,
}

impl TelegramReplySender {
    pub fn new(account: &str, transport: TelegramTransport) -> Result<Self, TransportError> {
        if !aelia_domain::valid_perception_id(account) {
            return Err(TransportError::InvalidRequest);
        }
        Ok(Self {
            account: account.into(),
            transport,
        })
    }
}

impl crate::storage::PlatformSender for TelegramReplySender {
    fn send(
        &mut self,
        claim: &crate::storage::DispatchClaim,
        text: &str,
    ) -> aelia_domain::PlatformReceipt {
        use aelia_domain::{Platform, PlatformReceipt};
        let target = &claim.intent().target;
        if target.scope.platform != Platform::TelegramBot
            || target.scope.account != self.account
            || text.is_empty()
            || text.chars().count() > 4096
        {
            return PlatformReceipt::DefinitiveFailure;
        }
        let parse_positive = |value: &str| value.parse::<i64>().ok().filter(|id| *id > 0);
        let Ok(chat) = target.scope.conversation.parse::<i64>() else {
            return PlatformReceipt::DefinitiveFailure;
        };
        let Some(reply) = parse_positive(&target.reply_to_message) else {
            return PlatformReceipt::DefinitiveFailure;
        };
        if chat == 0 {
            return PlatformReceipt::DefinitiveFailure;
        }
        let mut request = json!({"chat_id":chat,"text":text,"reply_parameters":{"message_id":reply,"allow_sending_without_reply":false}});
        if let Some(topic) = &target.scope.thread {
            let Some(topic) = parse_positive(topic) else {
                return PlatformReceipt::DefinitiveFailure;
            };
            request["message_thread_id"] = json!(topic);
        }
        match self.transport.call("sendMessage", &request) {
            Ok(message) if message.pointer("/chat/id").and_then(Value::as_i64) == Some(chat) => {
                if let Some(topic) = target.scope.thread.as_deref() {
                    let expected = topic.parse::<i64>().ok();
                    if message.get("message_thread_id").and_then(Value::as_i64) != expected {
                        return PlatformReceipt::Uncertain;
                    }
                }
                if let Some(id) = message
                    .get("message_id")
                    .and_then(Value::as_i64)
                    .filter(|id| *id > 0)
                {
                    PlatformReceipt::Acknowledged {
                        external_id: id.to_string(),
                    }
                } else {
                    PlatformReceipt::Uncertain
                }
            }
            Err(
                TransportError::RateLimited { .. }
                | TransportError::Api
                | TransportError::InvalidRequest,
            ) => PlatformReceipt::DefinitiveFailure,
            _ => PlatformReceipt::Uncertain,
        }
    }
}

fn api_result(status: reqwest::StatusCode, value: &Value) -> Result<&Value, TransportError> {
    let code = value.get("error_code").and_then(Value::as_u64);
    if status.as_u16() == 429 || code == Some(429) {
        return Err(TransportError::RateLimited {
            retry_after_seconds: value
                .get("parameters")
                .and_then(|value| value.get("retry_after"))
                .and_then(Value::as_u64),
        });
    }
    if code == Some(409) {
        return Err(TransportError::PollerConflict);
    }
    if value.get("ok").and_then(Value::as_bool) != Some(true) {
        return Err(TransportError::Api);
    }
    value.get("result").ok_or(TransportError::InvalidResponse)
}
