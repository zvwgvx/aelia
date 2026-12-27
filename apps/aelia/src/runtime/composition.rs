use super::{
    clock::now_ms,
    controller::{Controller, ControllerConfig},
    engine::{LiveEngine, LiveEngineConfig, resolve_command},
    perception::PerceptionGateway,
};
use crate::settings::{InitSettings, owner_root};
use aelia_domain::{InferenceCaller, MemoryBinding, MemoryReadBudget, RouteId};
use aelia_infra::{
    inference::gateway::{
        GatewayEndpoint, GatewayIngress, LlmGateway, OpenAiRoute, ephemeral_caller_key,
    },
    memory::hindsight::{HindsightConfig, worker::HindsightWorker},
    storage::SqliteStore,
    transport::HttpTransport,
};
use std::{
    cell::Cell,
    env,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

pub type Runtime = (
    PerceptionGateway<LiveEngine>,
    RuntimeClock,
    RuntimeFeatures,
    Option<Arc<GatewayEndpoint>>,
);

#[derive(Clone, Copy)]
pub struct RuntimeFeatures {
    pub reasoning: bool,
    pub memory: bool,
}

pub struct RuntimeClock {
    started: Instant,
    offset: Cell<u64>,
}

impl RuntimeClock {
    fn new(anchor: u64) -> Self {
        Self {
            started: Instant::now(),
            offset: Cell::new(anchor),
        }
    }

    pub fn now(&self) -> u64 {
        self.observe(now_ms(), self.started.elapsed())
    }

    fn observe(&self, wall: u64, elapsed: Duration) -> u64 {
        let elapsed_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        let offset = self.offset.get().max(wall.saturating_sub(elapsed_ms));
        self.offset.set(offset);
        offset.saturating_add(elapsed_ms)
    }
}

#[cfg(test)]
#[test]
fn runtime_clock_advances_past_suspend_without_rewinding_on_wall_correction() {
    let clock = RuntimeClock::new(1_000);
    assert_eq!(clock.observe(1_010, Duration::from_millis(10)), 1_010);
    assert_eq!(clock.observe(61_020, Duration::from_millis(20)), 61_020);
    assert_eq!(clock.observe(1_030, Duration::from_millis(30)), 61_030);
}

type LocalLlm = (Arc<GatewayEndpoint>, Option<String>);

pub fn start_llm_gateway(
    settings: &InitSettings,
    agent: bool,
    memory: bool,
) -> Result<Option<LocalLlm>, Box<dyn std::error::Error>> {
    start_llm_gateway_with_telemetry(settings, agent, memory, None)
}

fn start_llm_gateway_with_telemetry(
    settings: &InitSettings,
    agent: bool,
    memory: bool,
    telemetry: Option<aelia_infra::runtime_telemetry::RuntimeTelemetry>,
) -> Result<Option<LocalLlm>, Box<dyn std::error::Error>> {
    let config = &settings.config;
    let mut profiles = Vec::new();
    for (id, enabled) in [
        (RouteId::AgentPrimary, agent),
        (RouteId::MemoryExtract, memory),
        (RouteId::MemoryReflect, memory),
        (
            RouteId::AffectEvaluate,
            config.engine.route(RouteId::AffectEvaluate).is_enabled(),
        ),
    ] {
        if !enabled {
            continue;
        }
        let route = config.engine.route(id);
        let (context, output) = match id {
            RouteId::AgentPrimary => (
                u64::from(aelia_infra::engine::dsharness::session::LIVE_CONTEXT_TOKENS),
                u64::from(aelia_infra::engine::dsharness::session::LIVE_OUTPUT_TOKENS),
            ),
            RouteId::MemoryExtract => (131_072, 16_384),
            RouteId::MemoryReflect => (262_144, 32_768),
            RouteId::AffectEvaluate => (16_384, 4_096),
            _ => unreachable!(),
        };
        let model = aelia_infra::engine::dsharness::session::LIVE_MODEL;
        if route.model.as_deref() != Some(model) {
            return Err(format!(
                "{} model must be {model} for the approved live route",
                id.as_str()
            )
            .into());
        }
        if route.base_url.as_deref() != Some(aelia_infra::engine::dsharness::session::LIVE_GATEWAY)
        {
            return Err(format!(
                "{} base_url must be the approved 9Router endpoint",
                id.as_str()
            )
            .into());
        }
        if route.context_tokens != Some(context) || route.max_output_tokens != Some(output) {
            return Err(
                format!("{} requires a {context}/{output} token budget", id.as_str()).into(),
            );
        }
        let mut route = route.clone();
        match id {
            RouteId::AgentPrimary => route.streaming = true,
            RouteId::MemoryExtract | RouteId::MemoryReflect => route.structured_output = true,
            _ => (),
        }
        profiles.push((id, route));
    }
    let decision = config.engine.route(RouteId::CognitiveDecision);
    let decision = decision.enabled.then_some(decision);
    if let Some(decision) = decision {
        let primary = config.engine.route(RouteId::AgentPrimary);
        if decision.base_url.as_deref()
            != Some(aelia_infra::engine::dsharness::session::LIVE_GATEWAY)
            || decision.secret_ref != primary.secret_ref
        {
            return Err("cognitive.decision must use the existing approved 9Router origin and credential reference".into());
        }
    }
    if profiles.is_empty() && decision.is_none() {
        return Ok(None);
    }
    let decision = decision
        .map(|route| {
            use aelia_infra::inference::decision::DecisionTokenizer;
            let path = env::var_os("AELIA_DECISION_TOKENIZER")
                .map(std::path::PathBuf::from)
                .unwrap_or_else(|| owner_root().join("models/nemotron-decision-tokenizer.json"));
            DecisionTokenizer::load(&path).map(|tokenizer| (route, tokenizer))
        })
        .transpose()?;
    let gateway = LlmGateway::with_decision(
        profiles.iter().map(|(id, config)| OpenAiRoute {
            id: *id,
            config,
            reasoning: aelia_infra::engine::dsharness::session::LIVE_REASONING_EFFORT,
            developer_role: false,
        }),
        decision,
        config.core.allow_remote_egress,
    )?
    .with_runtime_telemetry(telemetry);
    let mut ingress = Vec::new();
    let mut agent_key = None;
    if agent {
        let key =
            ephemeral_caller_key().map_err(|_| "cannot create ephemeral DSHarness gateway key")?;
        ingress.push(GatewayIngress::new(
            InferenceCaller::Dsharness,
            RouteId::AgentPrimary,
            key.clone(),
        )?);
        agent_key = Some(key);
    }
    let mut port = 0;
    if memory {
        port = env::var("AELIA_LLM_GATEWAY_PORT")
            .unwrap_or_default()
            .parse::<u16>()
            .ok()
            .filter(|port| *port != 0)
            .ok_or(
                "Hindsight requires AELIA_LLM_GATEWAY_PORT and matching private gateway endpoints",
            )?;
        for (caller, route, variable) in [
            (
                InferenceCaller::HindsightRetain,
                RouteId::MemoryExtract,
                "AELIA_LLM_GATEWAY_RETAIN_KEY_REF",
            ),
            (
                InferenceCaller::HindsightReflect,
                RouteId::MemoryReflect,
                "AELIA_LLM_GATEWAY_REFLECT_KEY_REF",
            ),
            (
                InferenceCaller::HindsightDefault,
                RouteId::MemoryReflect,
                "AELIA_LLM_GATEWAY_DEFAULT_KEY_REF",
            ),
        ] {
            let reference =
                env::var(variable).map_err(|_| format!("Hindsight gateway requires {variable}"))?;
            let reference = aelia_domain::parse_secret_ref(&reference)?;
            let key = aelia_infra::transport::resolve_secret(&reference)
                .ok_or_else(|| format!("cannot resolve caller key from {variable}"))?;
            ingress.push(GatewayIngress::new(caller, route, key)?);
        }
    }
    let endpoint = GatewayEndpoint::start(gateway, port, ingress)?;
    Ok(Some((Arc::new(endpoint), agent_key)))
}

pub fn compose_runtime(settings: &InitSettings) -> Result<Runtime, Box<dyn std::error::Error>> {
    let config = &settings.config;
    let agent_route = config.engine.route(RouteId::AgentPrimary);
    let reasoning = agent_route.is_enabled();
    let hindsight = prepare_hindsight(settings)?;
    let memory = hindsight.is_some();
    let telemetry = aelia_infra::runtime_telemetry::RuntimeTelemetry::with_capacity(1024)
        .map_err(|_| "Invalid native telemetry capacity")?;
    let llm =
        start_llm_gateway_with_telemetry(settings, reasoning, memory, Some(telemetry.clone()))?;
    let engine = if reasoning {
        let installed = owner_root();
        let installed_sdk = installed.join("dsh/apps/cli/lib/bin.js");
        let (command, args) = if env::var_os("AELIA_DSH_PROBE_JS").is_none()
            && env::var_os("AELIA_DSH_COMMAND").is_none()
            && installed_sdk.is_absolute()
            && installed_sdk.is_file()
        {
            (
                "node".into(),
                vec![installed_sdk.to_string_lossy().into_owned()],
            )
        } else {
            resolve_command()?
        };
        let deploy = env::var_os("AELIA_DSH_PROFILE_DIR").map_or_else(
            || {
                let installed_profile = installed.join("profile");
                if installed_profile.is_dir() {
                    installed_profile
                } else {
                    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/dsh")
                }
            },
            std::path::PathBuf::from,
        );
        if !deploy.is_absolute() {
            return Err("AELIA_DSH_PROFILE_DIR must be an absolute path.".into());
        }
        let profile_patch = deploy.join("isolation-probe.patch.yml");
        let bridge_patch = deploy.join("mediation-probe.patch.yml");
        let (endpoint, Some(key)) = llm.as_ref().ok_or("agent gateway unavailable")? else {
            return Err("agent gateway caller unavailable".into());
        };
        LiveEngine::new(LiveEngineConfig {
            command,
            args,
            profile_patch,
            bridge_patch,
            gateway: Some((endpoint.clone(), key.clone())),
            max_tokens: aelia_infra::engine::dsharness::session::LIVE_OUTPUT_TOKENS,
        })
    } else {
        disabled_live_engine()
    };
    let controller_config = ControllerConfig::from_app(config)?;
    let store =
        SqliteStore::open_with_storage(&settings.state_dir, &settings.entity, config.storage)?;
    let wall_start = now_ms();
    let mut controller = Controller::boot_at(controller_config, store, engine, wall_start)?;
    let anchor = controller.current_state()?.updated_at.max(wall_start);
    if settings.config.participation.quiet_window_ms > 0 {
        controller
            .set_quiet_until(anchor.saturating_add(settings.config.participation.quiet_window_ms));
    }
    let mut gateway = PerceptionGateway::new(controller);
    gateway.set_runtime_telemetry(telemetry);
    let affect = config.engine.route(RouteId::AffectEvaluate);
    let decision = config.engine.route(RouteId::CognitiveDecision);
    if decision.is_enabled() {
        let (endpoint, _) = llm
            .as_ref()
            .ok_or("cognitive.decision gateway unavailable")?;
        gateway.configure_decision(
            endpoint.library(),
            Duration::from_millis(decision.deadline_ms),
        )?;
    }
    if reasoning && affect.is_enabled() {
        let (endpoint, _) = llm.as_ref().ok_or("affect gateway unavailable")?;
        gateway.configure_affect(
            endpoint.library(),
            affect
                .model
                .clone()
                .ok_or("affect.evaluate model missing")?,
            Duration::from_millis(affect.deadline_ms),
        )?;
    }
    if let Some(hindsight) = hindsight {
        register_hindsight(hindsight, &mut gateway)?;
    }
    Ok((
        gateway,
        RuntimeClock::new(anchor),
        RuntimeFeatures { reasoning, memory },
        llm.map(|(endpoint, _)| endpoint),
    ))
}

fn disabled_live_engine() -> LiveEngine {
    let deploy = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/dsh");
    let inert = LiveEngineConfig {
        command: "false".into(),
        args: Vec::new(),
        profile_patch: deploy.join("isolation-probe.patch.yml"),
        bridge_patch: deploy.join("mediation-probe.patch.yml"),
        gateway: None,
        max_tokens: aelia_infra::engine::dsharness::session::LIVE_OUTPUT_TOKENS,
    };
    LiveEngine::new(inert)
}

pub struct LiveHindsight {
    local_bank: Option<String>,
    scoped_banks: Vec<String>,
    base_url: String,
    secret_ref: aelia_domain::SecretRef,
    reflect_tokens: u32,
    transport: HttpTransport,
}

impl LiveHindsight {
    pub fn worker_for(
        &self,
        binding: &MemoryBinding,
    ) -> Result<HindsightWorker<HttpTransport>, Box<dyn std::error::Error>> {
        let allowed = if binding.conversation.is_some() {
            self.scoped_banks.contains(&binding.bank)
        } else {
            self.local_bank.as_ref() == Some(&binding.bank)
        };
        if !allowed || !binding.is_valid() {
            return Err(
                "The exact memory binding does not match a configured Hindsight bank.".into(),
            );
        }
        let config = HindsightConfig::from_route(
            &self.base_url,
            Some(binding.bank.clone()),
            self.secret_ref.clone(),
        )
        .and_then(|config| config.with_reflect_output_limit(self.reflect_tokens))
        .map_err(|error| format!("invalid Hindsight config: {error:?}"))?;
        Ok(HindsightWorker::new(config, self.transport.clone()))
    }
}

pub fn prepare_hindsight(
    settings: &InitSettings,
) -> Result<Option<LiveHindsight>, Box<dyn std::error::Error>> {
    let route = &settings.config.memory.hindsight;
    if !route.is_enabled() {
        return Ok(None);
    }
    let base_url = route
        .base_url
        .clone()
        .ok_or("memory.hindsight.base_url is required when Hindsight is enabled")?;
    if route.bank_id.is_none() && route.scoped_banks.is_empty() {
        return Err(
            "memory.hindsight.bank_id or scoped_banks is required when Hindsight is enabled".into(),
        );
    }
    let api_key = aelia_infra::transport::resolve_secret(&route.secret_ref)
        .filter(|key| !key.is_empty())
        .ok_or("memory.hindsight credential could not be resolved by secret reference")?;
    let reflect_route = settings.config.engine.route(RouteId::MemoryReflect);
    let reflect_tokens = u32::try_from(reflect_route.max_output_tokens.unwrap_or(32_768))
        .map_err(|_| "memory.reflect max_output_tokens does not fit u32")?;
    let transport =
        HttpTransport::with_deadline(base_url.clone(), api_key, Duration::from_secs(600))
            .map_err(|error| format!("Hindsight transport unavailable: {error:?}"))?;
    Ok(Some(LiveHindsight {
        local_bank: route.bank_id.clone(),
        scoped_banks: route.scoped_banks.clone(),
        base_url,
        secret_ref: route.secret_ref.clone(),
        reflect_tokens: reflect_tokens.min(32_768),
        transport,
    }))
}

fn register_hindsight(
    hindsight: LiveHindsight,
    gateway: &mut PerceptionGateway<LiveEngine>,
) -> Result<(), Box<dyn std::error::Error>> {
    let store = gateway.controller().store();
    let mut bindings = Vec::new();
    if let Some(bank) = &hindsight.local_bank {
        let binding = store
            .local_memory_binding()?
            .ok_or("canonical state has no local memory binding; run `aelia memory bind` first")?;
        if &binding.bank != bank {
            return Err("canonical local memory binding does not match the configured bank".into());
        }
        bindings.push(binding);
    }
    for bank in &hindsight.scoped_banks {
        let binding = store.memory_binding_for_bank(bank)?.ok_or_else(|| {
            format!("no canonical conversation binding for scoped bank {bank:?}; run `aelia memory bind-scope` first")
        })?;
        if binding.conversation.is_none() {
            return Err(format!("scoped bank {bank:?} is bound to owner-local memory").into());
        }
        bindings.push(binding);
    }
    for binding in bindings {
        gateway
            .register_memory_worker(binding.clone(), hindsight.worker_for(&binding)?)
            .map_err(|error| format!("could not register Hindsight memory worker: {error:?}"))?;
        let kernel = hindsight.worker_for(&binding)?;
        gateway
            .register_local_memory_reads(binding, MemoryReadBudget::EXTENDED, kernel)
            .map_err(|error| format!("could not register Hindsight memory reads: {error:?}"))?;
    }
    Ok(())
}
