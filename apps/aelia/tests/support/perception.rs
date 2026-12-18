use aelia::runtime::controller::{Controller, ControllerConfig};
use aelia::runtime::perception::{PerceptionGateway, PlatformIngress};
use aelia_domain::{
    AllowedScope, ConversationKind, EntityId, PerceptionConfig, Platform, PlatformConfig,
    SecretRef, SourceAccount,
};
use aelia_domain::{
    AttemptRef, EngineCancelStatus, EngineHealth, EnginePort, EngineRequest, EngineResult,
    ProviderError,
};
use aelia_infra::storage::SqliteStore;
use serde_json::{Value, json};

pub struct NoEngine;
impl EnginePort for NoEngine {
    fn execute(&mut self, _: &EngineRequest) -> Result<EngineResult, ProviderError> {
        panic!("platform ingress must not call the engine")
    }
    fn cancel(&mut self, _: AttemptRef) -> Result<EngineCancelStatus, ProviderError> {
        Err(ProviderError::Disabled)
    }
    fn health(&self) -> Result<EngineHealth, ProviderError> {
        Ok(EngineHealth::Unavailable)
    }
}

pub fn account(platform: Platform) -> SourceAccount {
    SourceAccount {
        platform,
        account: "fixture".into(),
    }
}

pub fn config() -> PerceptionConfig {
    let adapters = [
        Platform::DiscordBot,
        Platform::DiscordSelfbot,
        Platform::TelegramBot,
    ]
    .into_iter()
    .map(|platform| PlatformConfig {
        platform,
        account: "fixture".into(),
        enabled: true,
        secret_ref: SecretRef::Env("SYNTHETIC_FIXTURE_REF".into()),
        allowed_scopes: vec![
            AllowedScope {
                kind: ConversationKind::Direct,
                conversation: "42".into(),
                thread: None,
                observe: true,
                reply: true,
            },
            AllowedScope {
                kind: ConversationKind::Group,
                conversation: "-42".into(),
                thread: Some("7".into()),
                observe: true,
                reply: true,
            },
            AllowedScope {
                kind: ConversationKind::Group,
                conversation: "-43".into(),
                thread: None,
                observe: true,
                reply: false,
            },
        ],
    })
    .collect();
    PerceptionConfig { adapters }
}

pub fn gateway(path: &std::path::Path, config: PerceptionConfig) -> PerceptionGateway<NoEngine> {
    let entity = EntityId::new("aelia");
    let store = SqliteStore::open(path, &entity).unwrap();
    let controller = Controller::boot(
        ControllerConfig::new(entity, 1_000).with_perception(config),
        store,
        NoEngine,
    )
    .unwrap();
    PerceptionGateway::new(controller)
}

pub fn register(gateway: &mut PerceptionGateway<NoEngine>, platform: Platform) -> PlatformIngress {
    gateway.register(account(platform), 8, 64 * 1024).unwrap()
}

pub fn telegram_dm(update: i64, chat: i64, text: &str) -> Value {
    json!({"update_id":update,"message":{"message_id":update,"date":10,"chat":{"id":chat,"type":"private"},"from":{"id":51},"text":text}})
}

pub fn telegram_group(update: i64, text: &str) -> Value {
    json!({"update_id":update,"message":{"message_id":update,"date":10,"chat":{"id":-42,"type":"supergroup"},"message_thread_id":7,"from":{"id":51},"text":text}})
}
