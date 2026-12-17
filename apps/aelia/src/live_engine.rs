use aelia_domain::{
    AttemptRef, CapabilitySink, EngineCancelStatus, EngineCapabilities, EngineHealth, EnginePort,
    EngineRequest, EngineResult, ProviderError,
};
use aelia_infra::provider::llm_gateway::GatewayEndpoint;
use aelia_infra::provider::session_client::{
    DshSessionClient, DshSessionConfig, LIVE_MODEL, LIVE_PROVIDER, LIVE_TURN_TIMEOUT_MS,
};
use std::path::PathBuf;
use std::sync::Arc;
use tempfile::TempDir;

pub struct LiveEngineConfig {
    pub command: String,
    pub args: Vec<String>,
    pub profile_patch: PathBuf,
    pub bridge_patch: PathBuf,
    pub gateway: Option<(Arc<GatewayEndpoint>, String)>,
    pub max_tokens: u32,
}

thread_local! {
    static SESSION_COUNTER: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

pub struct LiveEngine {
    config: LiveEngineConfig,
    healthy: bool,
}

impl LiveEngine {
    pub fn new(config: LiveEngineConfig) -> Self {
        Self {
            config,
            healthy: false,
        }
    }

    fn spawn(&mut self, home: PathBuf, cwd: PathBuf) -> Result<DshSessionClient, ProviderError> {
        let (gateway, key) = self
            .config
            .gateway
            .as_ref()
            .ok_or(ProviderError::Unavailable)?;
        let client = DshSessionClient::spawn_live(
            DshSessionConfig {
                command: self.config.command.clone(),
                args: self.config.args.clone(),
                profile: "sdk-minimal".into(),
                profile_patch: Some(self.config.profile_patch.clone()),
                home,
                cwd,
                provider: LIVE_PROVIDER.into(),
                model: LIVE_MODEL.into(),
                max_tokens: self.config.max_tokens,
                request_timeout_ms: LIVE_TURN_TIMEOUT_MS,
            },
            &self.config.bridge_patch,
            gateway,
            key,
        )?;
        self.healthy = true;
        Ok(client)
    }
}

fn fresh_private_dir() -> Result<TempDir, ProviderError> {
    let mut builder = tempfile::Builder::new();
    builder.prefix("aelia-live-dsh-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    builder.tempdir().map_err(|_| ProviderError::Unavailable)
}

impl EnginePort for LiveEngine {
    fn capabilities(&self) -> EngineCapabilities {
        EngineCapabilities {
            profile_revision: Some("bb6cdc38265d7e445b9ae6e18ff025cc918a9b87"),
            native_tools_mediated: true,
            capture_off_verified: true,
            session_retention_verified: true,
            token_budget_verified: true,
            streaming: false,
            per_turn_cancel: false,
        }
    }

    fn prepare_session(
        &mut self,
        _request: &EngineRequest,
    ) -> Result<Option<String>, ProviderError> {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|_| ProviderError::Unavailable)?;
        let session = format!(
            "aelia-live-{}{:x}-{:x}",
            std::process::id(),
            nonce.as_nanos(),
            SESSION_COUNTER.with(|c| {
                let v = c.get();
                c.set(v.wrapping_add(1));
                v
            })
        );
        Ok(Some(session))
    }

    fn execute(&mut self, request: &EngineRequest) -> Result<EngineResult, ProviderError> {
        self.execute_with_capabilities(request, &mut NoopSink)
    }

    fn execute_with_capabilities(
        &mut self,
        request: &EngineRequest,
        sink: &mut dyn CapabilitySink,
    ) -> Result<EngineResult, ProviderError> {
        let home = fresh_private_dir()?;
        let cwd = fresh_private_dir()?;
        let mut client = self.spawn(home.path().into(), cwd.path().into())?;
        client.execute_with_capabilities(request, sink)
    }

    fn cancel(&mut self, _attempt: AttemptRef) -> Result<EngineCancelStatus, ProviderError> {
        Ok(EngineCancelStatus::NoPerTurnCancel)
    }

    fn health(&self) -> Result<EngineHealth, ProviderError> {
        Ok(if self.healthy {
            EngineHealth::Ready
        } else if self.config.gateway.is_none()
            || self.config.command.trim().is_empty()
            || self.config.max_tokens == 0
        {
            EngineHealth::Unavailable
        } else {
            EngineHealth::Degraded
        })
    }
}

struct NoopSink;

impl CapabilitySink for NoopSink {
    fn rejected(&mut self, _: aelia_domain::EngineCapabilityRequest) {}

    fn investigate(
        &mut self,
        _: aelia_domain::EngineMemoryRequest,
        _: std::time::Duration,
    ) -> aelia_domain::EngineMemoryOutcome {
        aelia_domain::EngineMemoryOutcome::Denied
    }
}

pub fn resolve_command() -> Result<(String, Vec<String>), String> {
    if let Ok(cli) = std::env::var("AELIA_DSH_PROBE_JS") {
        let cli = PathBuf::from(cli);
        if cli.is_absolute() && cli.is_file() {
            return Ok(("node".into(), vec![cli.to_string_lossy().into_owned()]));
        }
        return Err(format!(
            "AELIA_DSH_PROBE_JS must be an absolute existing file: {}",
            cli.display()
        ));
    }
    if let Ok(command) = std::env::var("AELIA_DSH_COMMAND") {
        let command = command.trim().to_owned();
        if command.is_empty() {
            return Err("AELIA_DSH_COMMAND must not be empty".into());
        }
        return Ok((command, Vec::new()));
    }
    Ok((
        "node".into(),
        vec!["/tmp/aelia-upstreams/dsh/apps/cli/lib/bin.js".into()],
    ))
}
