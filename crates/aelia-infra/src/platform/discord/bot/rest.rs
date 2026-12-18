use crate::{
    storage::{DispatchClaim, PlatformSender},
    transport::{HttpTransport, ProviderTransport},
};
use aelia_domain::{Platform, PlatformReceipt, ProviderError, valid_perception_id};
use serde_json::json;

pub struct DiscordBotReplySender {
    account: String,
    transport: HttpTransport,
}

impl DiscordBotReplySender {
    pub fn new(account: &str, token: &str) -> Result<Self, ProviderError> {
        Self::with_endpoint(account, token, "https://discord.com/api/v10")
    }

    pub fn for_loopback_fixture(
        account: &str,
        token: &str,
        endpoint: &str,
    ) -> Result<Self, ProviderError> {
        let url = reqwest::Url::parse(endpoint).map_err(|_| ProviderError::InvalidRequest)?;
        if url.scheme() != "http"
            || !url.host_str().is_some_and(|host| {
                host.trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
            })
        {
            return Err(ProviderError::ScopeDenied);
        }
        Self::with_endpoint(account, token, endpoint)
    }

    pub fn bot_actor(&self) -> Result<String, ProviderError> {
        let result = self
            .transport
            .get_json("/users/@me")
            .map_err(|_| ProviderError::Unavailable)?;
        if result.get("bot").and_then(serde_json::Value::as_bool) != Some(true) {
            return Err(ProviderError::ScopeDenied);
        }
        result
            .get("id")
            .and_then(serde_json::Value::as_str)
            .filter(|id| snowflake(id))
            .map(str::to_owned)
            .ok_or(ProviderError::InvalidRequest)
    }

    pub fn channel(
        &self,
        id: &str,
    ) -> Result<super::super::normalization::DiscordChannel, ProviderError> {
        if !snowflake(id) {
            return Err(ProviderError::InvalidRequest);
        }
        let result = self
            .transport
            .get_json(&format!("/channels/{id}"))
            .map_err(|_| ProviderError::Unavailable)?;
        if result.get("id").and_then(serde_json::Value::as_str) != Some(id) {
            return Err(ProviderError::ScopeDenied);
        }
        super::wire::parse_channel(&result).map_err(|_| ProviderError::InvalidRequest)
    }

    fn with_endpoint(account: &str, token: &str, endpoint: &str) -> Result<Self, ProviderError> {
        if !valid_perception_id(account)
            || token.is_empty()
            || token.len() > 256
            || !token
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_'))
        {
            return Err(ProviderError::InvalidRequest);
        }
        let transport = HttpTransport::with_authorization(
            endpoint,
            &format!("Bot {token}"),
            std::time::Duration::from_secs(5),
        )?;
        Ok(Self {
            account: account.into(),
            transport,
        })
    }
}

fn snowflake(value: &str) -> bool {
    value.parse::<u64>().is_ok_and(|id| id != 0)
}

impl PlatformSender for DiscordBotReplySender {
    fn send(&mut self, claim: &DispatchClaim, text: &str) -> PlatformReceipt {
        let intent = claim.intent();
        let target = &intent.target;
        let channel = target
            .scope
            .thread
            .as_ref()
            .unwrap_or(&target.scope.conversation);
        if target.scope.platform != Platform::DiscordBot
            || target.scope.account != self.account
            || !snowflake(channel)
            || !snowflake(&target.reply_to_message)
            || text.is_empty()
            || text.chars().count() > 2000
        {
            return PlatformReceipt::DefinitiveFailure;
        }
        let result = self.transport.post_json(&format!("/channels/{channel}/messages"), &json!({
            "content":text, "allowed_mentions":{"parse":[],"replied_user":false},
            "message_reference":{"message_id":target.reply_to_message,"channel_id":channel,"fail_if_not_exists":true},
            "nonce":intent.delivery_id.0.to_string(), "enforce_nonce":true,
        }));
        match result {
            Ok(value)
                if value.get("channel_id").and_then(serde_json::Value::as_str)
                    == Some(channel.as_str()) =>
            {
                value
                    .get("id")
                    .and_then(serde_json::Value::as_str)
                    .filter(|id| snowflake(id))
                    .map_or(PlatformReceipt::Uncertain, |external_id| {
                        PlatformReceipt::Acknowledged {
                            external_id: external_id.into(),
                        }
                    })
            }
            _ => PlatformReceipt::Uncertain,
        }
    }
}
