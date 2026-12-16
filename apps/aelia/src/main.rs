#![forbid(unsafe_code)]

#[cfg(unix)]
mod serve_control;

use aelia::controller::{
    Controller, ControllerConfig, ControllerError, DisabledEngine, IngestOutcome, LocalSubmission,
    LocalTurnStatus, elapsed_us,
};
use aelia::live_engine::{LiveEngine, live_engine_config, resolve_command};
use aelia::perception_gateway::{GatewayControl, PerceptionGateway};
use aelia_core::tasks::TransitionError;
use aelia_domain::{
    BeliefUpdate, CanonicalCommand, CommitError, CommitOutcome, CommitStatus, DeliveryId, EntityId,
    IngressError, LocalTerminal, MemoryBinding, MemoryReadBudget, Retention, RouteId,
};
use aelia_infra::provider::hindsight_worker::HindsightWorker;
use aelia_infra::provider::{HindsightConfig, HttpTransport};
use aelia_infra::storage::{BeliefChange, CanonicalWriter, ExportPackage, SqliteStore};
use std::io::{BufRead, Read, Write};
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{env, process::ExitCode};

use aelia::settings::InitSettings;
use serde::Deserialize;

#[derive(Clone, Copy)]
enum ChatMode {
    Text,
    Jsonl,
}

struct TerminalPresenter<'a> {
    control: &'a GatewayControl,
    terminal: LocalTerminal,
    chat: bool,
}

impl TerminalPresenter<'_> {
    fn render_reply(
        &self,
        outcome: &mut IngestOutcome,
        write: impl FnOnce(&mut std::io::StdoutLock<'_>, &str, u64, u64) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        let intent = outcome
            .presentation
            .take()
            .ok_or_else(|| std::io::Error::other("Local output has no authorized presentation."))?;
        if intent.target.terminal != self.terminal {
            return Err(std::io::Error::other(
                "Local presentation belongs to a different terminal.",
            ));
        }
        let text = outcome
            .local_output
            .take()
            .ok_or_else(|| std::io::Error::other("Local presentation has no draft."))?;
        let claim = self
            .control
            .claim_presentation(intent.delivery_id, self.terminal, text)
            .map_err(|error| {
                std::io::Error::other(format!("Local presentation refused: {error:?}"))
            })?
            .recv()
            .map_err(std::io::Error::other)?;
        let claim = match claim {
            Ok(claim) => claim,
            Err(ControllerError::Task(TransitionError::StaleAttempt) | ControllerError::Paused) => {
                outcome.status = LocalTurnStatus::Fenced;
                return Ok(());
            }
            Err(error) => return Err(std::io::Error::other(error)),
        };
        let (rendered, completion) = {
            let mut output = std::io::stdout().lock();
            claim.render(&mut output, |output, text| {
                write(output, text, intent.response_id.0, intent.delivery_id.0)
            })
        };
        let receipt = self
            .control
            .record_presentation(completion, self.chat.then_some(self.terminal.0))
            .map_err(|_| {
                std::io::Error::other(
                    "Local presentation receipt is uncertain; do not replay the reply.",
                )
            })?
            .recv()
            .map_err(|_| {
                std::io::Error::other(
                    "Local presentation receipt is uncertain; do not replay the reply.",
                )
            })?;
        rendered?;
        match receipt {
            Ok(Some(_)) => Ok(()),
            _ => Err(std::io::Error::other(
                "Local presentation receipt is uncertain; do not replay the reply.",
            )),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChatInput {
    speaker: String,
    addressed: Option<String>,
    text: String,
}

fn main() -> ExitCode {
    let mut args = env::args_os().skip(1);
    match args.next() {
        None => help(),
        Some(flag) if flag == "init" => match InitSettings::load(args) {
            Ok(settings) => match CanonicalWriter::start_with_storage(
                &settings.state_dir,
                &settings.entity,
                16,
                settings.config.storage,
            ) {
                Ok(_writer) => {
                    println!("entity={}", settings.entity.as_str());
                    // Startup shows the effective non-secret config; secret
                    // references only, never resolved values.
                    print!("{}", settings.config.redacted_display());
                    ExitCode::SUCCESS
                }
                Err(error) => failure(&error.to_string()),
            },
            Err(message) => failure(&message.to_string()),
        },
        Some(flag) if flag == "status" => match (args.next(), args.next()) {
            (Some(path), None) if Path::new(&path).is_absolute() => {
                match SqliteStore::inspect_existing(Path::new(&path)) {
                    Ok((entity, head)) => {
                        println!(
                            "entity={}\nstate_revision={}\nsequence={}\npending_jobs={}",
                            entity.as_str(),
                            head.state_revision,
                            head.sequence,
                            head.pending_jobs
                        );
                        ExitCode::SUCCESS
                    }
                    Err(error) => failure(&error.to_string()),
                }
            }
            _ => usage_error(),
        },
        Some(flag) if flag == "local-text" => local_text(&mut args),
        Some(flag) if flag == "chat" => chat(args),
        Some(flag) if flag == "serve" => serve(args),
        #[cfg(unix)]
        Some(flag) if flag == "control" => local_control(args),
        Some(flag) if flag == "memory" => owner_memory(args),
        Some(flag) if flag == "belief" => owner_belief(args),
        Some(flag) if flag == "checkpoint" => checkpoint(args),
        Some(flag) if flag == "restore" => restore(args),
        Some(flag) if flag == "--help" || flag == "-h" => {
            if args.next().is_none() {
                help()
            } else {
                usage_error()
            }
        }
        Some(flag) if flag == "--version" || flag == "-V" => {
            if args.next().is_some() {
                return usage_error();
            }
            println!("aelia {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        Some(_) => usage_error(),
    }
}

/// Both forms use the Controller; omitting --state-dir keeps the store in memory.
fn local_text(args: &mut std::iter::Skip<std::env::ArgsOs>) -> ExitCode {
    let mut settings_args = Vec::new();
    loop {
        match args.next() {
            None => return usage_error(),
            Some(token)
                if matches!(
                    token.to_str(),
                    Some("--config" | "--state-dir" | "--entity-id")
                ) =>
            {
                let Some(value) = args.next() else {
                    return usage_error();
                };
                settings_args.extend([token, value]);
            }
            Some(speaker) => {
                let (Some(addressed), Some(text), None) = (args.next(), args.next(), args.next())
                else {
                    return usage_error();
                };
                let (Some(speaker), Some(addressed), Some(text)) =
                    (speaker.to_str(), addressed.to_str(), text.to_str())
                else {
                    return usage_error();
                };
                if speaker.trim().is_empty()
                    || addressed.trim().is_empty()
                    || text.trim().is_empty()
                {
                    return usage_error();
                }
                if settings_args.is_empty() && env::var_os("AELIA_STATE_DIR").is_none() {
                    return run_ephemeral_local_turn(speaker, addressed, text);
                }
                let settings = match InitSettings::load(settings_args.into_iter()) {
                    Ok(settings) => settings,
                    Err(error) => return failure(&error.to_string()),
                };
                return run_configured_local_turn(&settings, speaker, addressed, text);
            }
        }
    }
}

fn chat(mut args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
    let Some(mut first) = args.next() else {
        return usage_error();
    };
    let mode = if first == "--jsonl" {
        let Some(next) = args.next() else {
            return usage_error();
        };
        first = next;
        ChatMode::Jsonl
    } else {
        ChatMode::Text
    };
    let arguments = match first.to_str() {
        Some(flag) if flag.starts_with('-') => {
            std::iter::once(first).chain(args).collect::<Vec<_>>()
        }
        Some(path) if Path::new(path).is_absolute() && args.next().is_none() => vec![first],
        _ => return usage_error(),
    };
    let settings = match InitSettings::load(arguments.into_iter()) {
        Ok(settings) => settings,
        Err(error) => return failure(&error.to_string()),
    };
    let (mut gateway, clock, _features) = match compose_runtime(&settings) {
        Ok(runtime) => runtime,
        Err(error) => return failure(&error.to_string()),
    };
    let session = match gateway.controller().store().head() {
        Ok(head) => head.sequence,
        Err(error) => return failure(&error.to_string()),
    };
    let updates = match gateway.subscribe_local_updates() {
        Ok(updates) => updates,
        Err(_) => return failure("Could not open the local presentation stream."),
    };
    let (control, runner) = match gateway.start(move || clock.now(), |_, _| {}) {
        Ok(runtime) => runtime,
        Err(_) => return failure("Could not start the runtime coordinator."),
    };
    #[cfg(unix)]
    let endpoint = match serve_control::Endpoint::start(&settings.state_dir, control.clone(), false)
    {
        Ok(endpoint) => endpoint,
        Err(_) => {
            drop(control);
            let _ = runner.join();
            return failure("Could not bind the private runtime control socket.");
        }
    };
    let terminal = LocalTerminal(session);
    let async_control = control.clone();
    let presenter = std::thread::Builder::new()
        .name("aelia-chat-presentation".into())
        .spawn(move || {
            let presenter = TerminalPresenter {
                control: &async_control,
                terminal,
                chat: true,
            };
            for update in updates {
                mode.render(&presenter, None, None, update)?;
            }
            Ok::<(), std::io::Error>(())
        });
    let input = if presenter.is_ok() {
        let presenter = TerminalPresenter {
            control: &control,
            terminal,
            chat: true,
        };
        run_chat(&presenter, settings.entity.as_str(), mode)
    } else {
        Err(std::io::Error::other("could not start local presentation"))
    };
    #[cfg(unix)]
    drop(endpoint);
    let _ = control.drain(Instant::now() + Duration::from_millis(500));
    drop(control);
    let report = runner.join();
    let presentation = presenter.is_ok_and(|presenter| presenter.join().is_ok_and(|r| r.is_ok()));
    match (input, report, presentation) {
        (Err(error), _, _) => failure(&error.to_string()),
        (_, Err(_), _) => failure("Runtime coordinator stopped unexpectedly."),
        (_, _, false) => failure("Chat could not present all completed updates."),
        (Ok(()), Ok(report), true)
            if report.local_updates_unrendered != 0 || report.local_presentation_errors != 0 =>
        {
            failure("Some local presentations did not settle.")
        }
        (Ok(()), Ok(_), true) => ExitCode::SUCCESS,
    }
}

fn run_chat(
    presenter: &TerminalPresenter<'_>,
    addressed: &str,
    mode: ChatMode,
) -> std::io::Result<()> {
    let session = presenter.terminal.0;
    let stdin = std::io::stdin();
    let mut input = stdin.lock();
    let mut bytes = Vec::new();
    let mut line_no = 0u64;
    let mut turn_no = 0u64;
    let max_bytes = match mode {
        ChatMode::Text => LocalSubmission::MAX_TEXT_BYTES,
        ChatMode::Jsonl => 6 * LocalSubmission::MAX_TEXT_BYTES + 2 * 128 + 128,
    };
    loop {
        bytes.clear();
        let limit = max_bytes + 2;
        if (&mut input)
            .take(limit as u64)
            .read_until(b'\n', &mut bytes)?
            == 0
        {
            return Ok(());
        }
        line_no += 1;
        if bytes.len() == limit && !bytes.ends_with(b"\n") {
            input.skip_until(b'\n')?;
            mode.ingress_error(Some(line_no), IngressError::Invalid)?;
            continue;
        }
        let Ok(line) = std::str::from_utf8(&bytes) else {
            mode.ingress_error(Some(line_no), IngressError::Invalid)?;
            continue;
        };
        let trimmed = line.trim();
        let entry = match mode {
            ChatMode::Text => match trimmed {
                "quit" | "exit" => return Ok(()),
                "" => continue,
                text => ChatInput {
                    speaker: "cli-user".into(),
                    addressed: Some(addressed.into()),
                    text: text.into(),
                },
            },
            ChatMode::Jsonl => {
                if trimmed.starts_with('{')
                    && let Ok(entry) = serde_json::from_str(trimmed)
                {
                    entry
                } else {
                    mode.ingress_error(Some(line_no), IngressError::Invalid)?;
                    continue;
                }
            }
        };
        let ChatInput {
            speaker,
            addressed,
            text,
        } = entry;
        let submission = LocalSubmission {
            speaker,
            addressed,
            text,
            request_id: format!("cli-chat:{session}:{turn_no}"),
        };
        turn_no += 1;
        let started = matches!(mode, ChatMode::Jsonl).then(Instant::now);
        match presenter
            .control
            .submit_terminal(presenter.terminal, true, submission)
        {
            Ok(reply) => {
                let result = reply.recv().map_err(std::io::Error::other)?;
                mode.render(presenter, Some(line_no), started.map(elapsed_us), result)?;
            }
            Err(IngressError::Unavailable) => {
                return Err(std::io::Error::other("local runtime is unavailable"));
            }
            Err(error) => mode.ingress_error(Some(line_no), error)?,
        }
    }
}

impl ChatMode {
    fn render(
        self,
        presenter: &TerminalPresenter<'_>,
        line: Option<u64>,
        result_latency_us: Option<u64>,
        result: Result<IngestOutcome, ControllerError>,
    ) -> std::io::Result<()> {
        let mut outcome = match result {
            Ok(outcome) => outcome,
            Err(error) if matches!(self, Self::Jsonl) => {
                let status = match error {
                    ControllerError::Task(TransitionError::DeadlineExpired) => {
                        LocalTurnStatus::Timeout
                    }
                    ControllerError::Task(TransitionError::StaleAttempt) => LocalTurnStatus::Fenced,
                    ControllerError::Task(_) => LocalTurnStatus::Failed,
                    _ => LocalTurnStatus::Refused,
                };
                return write_chat_lines(serde_json::json!({
                    "line": line,
                    "status": status,
                    "result_latency_us": result_latency_us,
                    "error": format!("{:?}", IngressError::from(error)),
                }));
            }
            Err(error) => return write_chat_lines(format_args!("error: {error}")),
        };
        if outcome.local_output.is_some() {
            let decision = &outcome.decision;
            let decision_line = decision.outcome.as_str();
            let mut frame = if matches!(self, Self::Jsonl) {
                Some(chat_frame(line, result_latency_us, &outcome))
            } else {
                None
            };
            let mut wrote = false;
            presenter.render_reply(&mut outcome, |stdout, text, response, delivery| {
                wrote = true;
                if let Some(frame) = &mut frame {
                    frame["output"] = serde_json::Value::from(text);
                    frame["response_id"] = serde_json::Value::from(response);
                    frame["delivery_id"] = serde_json::Value::from(delivery);
                    writeln!(stdout, "{frame}")
                } else {
                    writeln!(stdout, "{decision_line}\n{text}")
                }
            })?;
            if wrote {
                return Ok(());
            }
        }
        if matches!(self, Self::Jsonl) {
            return write_chat_lines(chat_frame(line, result_latency_us, &outcome));
        }
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "{}", outcome.decision.outcome.as_str())?;
        if let Some(error) = outcome.engine_error {
            writeln!(stdout, "engine-error: {error}")?;
        } else if outcome.status == LocalTurnStatus::Fenced {
            writeln!(stdout, "presentation: fenced")?;
        }
        stdout.flush()
    }

    fn ingress_error(self, line: Option<u64>, error: IngressError) -> std::io::Result<()> {
        match self {
            Self::Text => write_chat_lines(format_args!("error: {error:?}")),
            Self::Jsonl => write_chat_lines(serde_json::json!({
                "line": line,
                "status": LocalTurnStatus::Refused,
                "error": format!("{error:?}"),
            })),
        }
    }
}

fn chat_frame(
    line: Option<u64>,
    result_latency_us: Option<u64>,
    outcome: &IngestOutcome,
) -> serde_json::Value {
    serde_json::json!({
        "line": line,
        "sequence": outcome.sequence,
        "decision": outcome.decision,
        "task_id": outcome.task_id.map(|id| id.0),
        "output": null,
        "response_id": null,
        "delivery_id": null,
        "engine_error": outcome.engine_error,
        "status": outcome.status,
        "result_latency_us": result_latency_us,
        "engine_attempt": outcome.engine_attempt,
    })
}

fn write_chat_lines(line: impl std::fmt::Display) -> std::io::Result<()> {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{line}")?;
    stdout.flush()
}

fn run_ephemeral_local_turn(speaker: &str, addressed: &str, text: &str) -> ExitCode {
    let entity = EntityId::new("aelia");
    let store = match SqliteStore::in_memory(&entity) {
        Ok(store) => store,
        Err(error) => return failure(&error.to_string()),
    };
    let mut controller =
        match Controller::boot(ControllerConfig::new(entity, 1_000), store, DisabledEngine) {
            Ok(controller) => controller,
            Err(error) => return failure(&error.to_string()),
        };
    let _ = controller.tick(now_ms());
    render_local_turn(controller.ingest_local_text(
        Some(speaker),
        Some(addressed),
        text,
        "cli-local-text:0",
        None,
        now_ms,
    ))
}

fn run_configured_local_turn(
    settings: &InitSettings,
    speaker: &str,
    addressed: &str,
    text: &str,
) -> ExitCode {
    let (gateway, clock, _features) = match compose_runtime(settings) {
        Ok(runtime) => runtime,
        Err(error) => return failure(&error.to_string()),
    };
    let sequence = match gateway.controller().store().head() {
        Ok(head) => head.sequence,
        Err(error) => return failure(&error.to_string()),
    };
    let (control, runner) = match gateway.start(move || clock.now(), |_, _| {}) {
        Ok(runtime) => runtime,
        Err(_) => return failure("Could not start the runtime coordinator."),
    };
    let terminal = LocalTerminal(sequence);
    let reply = control.submit_terminal(
        terminal,
        false,
        LocalSubmission {
            speaker: speaker.into(),
            addressed: Some(addressed.into()),
            text: text.into(),
            request_id: format!("cli-local-text:{sequence}"),
        },
    );
    let outcome = reply.and_then(|reply| reply.recv().map_err(|_| IngressError::Unavailable));
    let result = (|| {
        let mut outcome = outcome
            .map_err(|error| format!("Local turn refused: {error:?}"))?
            .map_err(|error| error.to_string())?;
        let decision = outcome.decision.outcome.as_str();
        if outcome.local_output.is_some() {
            let presenter = TerminalPresenter {
                control: &control,
                terminal,
                chat: false,
            };
            presenter
                .render_reply(&mut outcome, |stdout, text, _, _| {
                    writeln!(stdout, "{decision}\n{text}")
                })
                .map_err(|error| error.to_string())?;
            if outcome.status == LocalTurnStatus::Fenced {
                return Err("Local presentation was fenced.".to_owned());
            }
        } else {
            write_chat_lines(decision).map_err(|error| error.to_string())?;
        }
        outcome.engine_error.map_or(Ok(()), Err)
    })();
    let _ = control.drain(Instant::now() + Duration::from_millis(500));
    drop(control);
    match (runner.join(), result) {
        (Err(_), _) => failure("Runtime coordinator stopped unexpectedly."),
        (_, Err(error)) => failure(&error),
        (Ok(report), Ok(())) if report.local_presentation_errors == 0 => ExitCode::SUCCESS,
        _ => failure("Local presentation did not settle."),
    }
}

fn render_local_turn(result: Result<IngestOutcome, ControllerError>) -> ExitCode {
    match result {
        Ok(outcome) => {
            println!("{}", outcome.decision.outcome.as_str());
            if let Some(output) = outcome.local_output {
                println!("{output}");
            }
            if let Some(error) = outcome.engine_error {
                return failure(&error);
            }
            ExitCode::SUCCESS
        }
        Err(error) => failure(&error.to_string()),
    }
}

type Runtime = (PerceptionGateway<LiveEngine>, RuntimeClock, RuntimeFeatures);

#[derive(Clone, Copy)]
struct RuntimeFeatures {
    reasoning: bool,
    memory: bool,
}

struct RuntimeClock {
    anchor: u64,
    started: Instant,
}

impl RuntimeClock {
    fn now(&self) -> u64 {
        self.anchor
            .saturating_add(u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX))
    }
}

fn compose_runtime(settings: &InitSettings) -> Result<Runtime, Box<dyn std::error::Error>> {
    let config = &settings.config;
    let agent_route = config.engine.route(RouteId::AgentPrimary);
    let reasoning = agent_route.is_enabled();
    let engine = if reasoning {
        let (command, args) =
            resolve_command().map_err(|error| -> Box<dyn std::error::Error> { error.into() })?;
        let deploy = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/dsh");
        let profile_patch = deploy.join("isolation-probe.patch.yml");
        let bridge_patch = deploy.join("mediation-probe.patch.yml");
        let live_config =
            live_engine_config(agent_route, command, args, profile_patch, bridge_patch)?;
        LiveEngine::new(live_config)
    } else {
        disabled_live_engine()
    };
    let hindsight = prepare_hindsight(settings)?;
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
    let memory = hindsight.is_some();
    if let Some(hindsight) = hindsight {
        register_hindsight(hindsight, &mut gateway)?;
    }
    Ok((
        gateway,
        RuntimeClock {
            anchor,
            started: Instant::now(),
        },
        RuntimeFeatures { reasoning, memory },
    ))
}

fn disabled_live_engine() -> LiveEngine {
    let deploy = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/dsh");
    let inert = aelia::live_engine::LiveEngineConfig {
        command: "false".into(),
        args: Vec::new(),
        profile_patch: deploy.join("isolation-probe.patch.yml"),
        bridge_patch: deploy.join("mediation-probe.patch.yml"),
        secret: aelia_domain::SecretRef::Unavailable,
        max_tokens: aelia_infra::provider::session_client::LIVE_OUTPUT_TOKENS,
    };
    LiveEngine::new(inert)
}

struct LiveHindsight {
    bank: String,
    worker: HindsightWorker<HttpTransport>,
    kernel: HindsightWorker<HttpTransport>,
}

fn prepare_hindsight(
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
    let bank_id = route
        .bank_id
        .clone()
        .ok_or("memory.hindsight.bank_id is required when Hindsight is enabled")?;
    let api_key = aelia_infra::provider::transport::resolve_secret(&route.secret_ref)
        .filter(|key| !key.is_empty())
        .ok_or("memory.hindsight credential could not be resolved by secret reference")?;
    let reflect_route = settings.config.engine.route(RouteId::MemoryReflect);
    let reflect_tokens = u32::try_from(reflect_route.max_output_tokens.unwrap_or(32_768))
        .map_err(|_| "memory.reflect max_output_tokens does not fit u32")?;
    let mut hindsight_config =
        HindsightConfig::from_route(&base_url, Some(bank_id.clone()), route.secret_ref.clone())
            .map_err(|error| -> Box<dyn std::error::Error> {
                format!("invalid Hindsight config: {error:?}").into()
            })?;
    hindsight_config = hindsight_config
        .with_reflect_output_limit(reflect_tokens.min(32_768))
        .map_err(|error| -> Box<dyn std::error::Error> {
            format!("invalid reflect limit: {error:?}").into()
        })?;
    let transport = || {
        HttpTransport::with_deadline(base_url.clone(), api_key.clone(), Duration::from_secs(600))
            .map_err(|error| -> Box<dyn std::error::Error> {
                format!("Hindsight transport unavailable: {error:?}").into()
            })
    };
    Ok(Some(LiveHindsight {
        bank: bank_id,
        worker: HindsightWorker::new(hindsight_config.clone(), transport()?),
        kernel: HindsightWorker::new(hindsight_config, transport()?),
    }))
}

fn register_hindsight(
    hindsight: LiveHindsight,
    gateway: &mut PerceptionGateway<LiveEngine>,
) -> Result<(), Box<dyn std::error::Error>> {
    let binding = gateway
        .controller()
        .store()
        .local_memory_binding()?
        .ok_or("canonical state has no local memory binding; run `aelia memory bind` first")?;
    if binding.bank != hindsight.bank {
        return Err(format!(
            "canonical memory binding bank {:?} does not match configured bank {:?}",
            binding.bank, hindsight.bank
        )
        .into());
    }
    gateway
        .register_memory_worker(binding.clone(), hindsight.worker)
        .map_err(|error| -> Box<dyn std::error::Error> {
            format!("could not register Hindsight memory worker: {error:?}").into()
        })?;
    gateway
        .register_local_memory_reads(binding, MemoryReadBudget::EXTENDED, hindsight.kernel)
        .map_err(|error| -> Box<dyn std::error::Error> {
            format!("could not register Hindsight memory reads: {error:?}").into()
        })?;
    Ok(())
}

fn serve(args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
    let settings = match InitSettings::load(args) {
        Ok(settings) => settings,
        Err(error) => return failure(&error.to_string()),
    };
    let (gateway, clock, features) = match compose_runtime(&settings) {
        Ok(runtime) => runtime,
        Err(error) => return failure(&error.to_string()),
    };
    let health = gateway.controller().health();
    let reasoning = if features.reasoning {
        "live"
    } else {
        "unavailable"
    };
    let memory = if features.memory { "live" } else { "disabled" };
    let (control, runner) = match gateway.start(move || clock.now(), |_, _| {}) {
        Ok(runtime) => runtime,
        Err(_) => return failure("Could not start the runtime coordinator."),
    };
    #[cfg(unix)]
    let _endpoint = match serve_control::Endpoint::start(&settings.state_dir, control, true) {
        Ok(endpoint) => endpoint,
        Err(_) => {
            let _ = runner.join();
            return failure("Could not bind the private runtime control socket.");
        }
    };
    #[cfg(not(unix))]
    let _control = control;
    println!("lifecycle={health}\nreasoning={reasoning}\nperception=disabled\nmemory={memory}");
    let _ = std::io::stdout().flush();
    match runner.join() {
        Ok(_) => ExitCode::SUCCESS,
        Err(_) => failure("Runtime coordinator stopped unexpectedly."),
    }
}

#[cfg(unix)]
fn local_control(mut args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
    use serve_control::Operation;
    let (Some(operation), Some(state_dir), task, None) =
        (args.next(), args.next(), args.next(), args.next())
    else {
        return usage_error();
    };
    let state_dir = Path::new(&state_dir);
    if !state_dir.is_absolute() {
        return usage_error();
    }
    let operation = match (operation.to_str(), task.as_deref()) {
        (Some("pause"), None) => Operation::Pause,
        (Some("resume"), None) => Operation::Resume,
        (Some("stop"), None) => Operation::Stop,
        (Some("status"), None) => Operation::Status,
        (Some("cancel"), Some(task)) => {
            let Some(task) = task.to_str().and_then(serve_control::parse_task_id) else {
                return usage_error();
            };
            Operation::Cancel(task)
        }
        (Some("review-goal"), Some(goal)) => {
            let Some(goal) = goal.to_str() else {
                return usage_error();
            };
            Operation::ReviewGoal(goal)
        }
        _ => return usage_error(),
    };
    match serve_control::request(state_dir, operation) {
        Ok(Some(result)) => {
            print!("{result}");
            ExitCode::SUCCESS
        }
        Ok(None) => ExitCode::SUCCESS,
        Err(error)
            if matches!(operation, Operation::Cancel(_) | Operation::ReviewGoal(_))
                && error.kind() == std::io::ErrorKind::TimedOut =>
        {
            failure(&error.to_string())
        }
        Err(_) => failure("Could not complete the private runtime control request."),
    }
}

fn owner_memory(mut args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
    let Some(operation) = args.next() else {
        return usage_error();
    };
    match operation.to_str() {
        Some("export") => return owner_export_memory(args),
        Some("import") => return owner_import_memory(args),
        _ => {}
    }
    let Some(key) = args.next() else {
        return usage_error();
    };
    let Some(key) = key
        .to_str()
        .filter(|id| aelia_domain::valid_perception_id(id))
    else {
        return usage_error();
    };
    if operation == "bind" {
        return owner_bind_memory(key, args);
    }
    if operation == "retain-presentation" {
        return owner_retain_presentation(key, args);
    }
    let Some(argument) = args.next() else {
        return usage_error();
    };
    let source = match (operation.to_str(), argument.to_str()) {
        (Some("retain"), Some("--index-eligible")) => None,
        (Some("correct"), Some(sequence)) => match positive_sqlite_id(sequence) {
            Some(sequence) => Some(sequence),
            None => return usage_error(),
        },
        _ => return usage_error(),
    };
    let Some(first) = args.next() else {
        return usage_error();
    };
    let settings = match existing_owner_state(std::iter::once(first).chain(args)) {
        Ok(settings) => settings,
        Err(error) => return failure(&error.to_string()),
    };
    let text = match read_experience_text() {
        Ok(text) => text,
        Err(message) => return failure(message),
    };
    let command = match source {
        None => CanonicalCommand::Experience {
            key: key.into(),
            source: "local-operator-report".into(),
            text,
            retention: Retention::IndexEligible,
        },
        Some(source_sequence) => CanonicalCommand::CorrectLocalExperience {
            key: key.into(),
            source_sequence,
            text,
        },
    };
    print_experience_receipt(
        open_owner_store(&settings).and_then(|mut store| store.commit(&command)),
    )
}

fn owner_export_memory(mut args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
    if !args.next().is_some_and(|arg| arg == "--retained-local") {
        return usage_error();
    }
    let settings = match existing_owner_state(args) {
        Ok(settings) => settings,
        Err(error) => return failure(&error.to_string()),
    };
    let result = (|| {
        let store = SqliteStore::open_with_storage(
            &settings.state_dir,
            &settings.entity,
            settings.config.storage,
        )?;
        let binding = store
            .local_memory_binding()?
            .ok_or(CommitError::InvalidInput)?;
        store.export_memory_history(&binding)?.to_json()
    })();
    match result {
        Ok(bytes) => {
            let mut output = std::io::stdout().lock();
            if output
                .write_all(&bytes)
                .and_then(|()| output.flush())
                .is_err()
            {
                return failure("Could not write the portable memory package.");
            }
            ExitCode::SUCCESS
        }
        Err(error) => failure(&error.to_string()),
    }
}

fn owner_import_memory(mut args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
    let (Some(flag), Some(authority)) = (args.next(), args.next()) else {
        return usage_error();
    };
    let authority = Path::new(&authority);
    if flag != "--ledger-from" || !authority.is_absolute() {
        return usage_error();
    }
    let settings = match existing_owner_state(args) {
        Ok(settings) => settings,
        Err(error) => return failure(&error.to_string()),
    };
    let mut bytes = Vec::new();
    if std::io::stdin()
        .lock()
        .take(ExportPackage::MAX_ENCODED_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .is_err()
    {
        return failure("Could not read the portable memory package.");
    }
    let result = (|| {
        let package = ExportPackage::from_json(&bytes)?;
        let (entity, _) = SqliteStore::inspect_existing(authority)?;
        if entity != settings.entity {
            return Err(CommitError::EntityMismatch);
        }
        let authority = SqliteStore::open(authority, &entity)?;
        open_owner_store(&settings)?.import_memory(&package, &authority)
    })();
    match result {
        Ok(report) => {
            println!(
                "experiences={}\nbeliefs={}\nsuppressed={}\nduplicates={}",
                report.experiences, report.beliefs, report.suppressed, report.duplicates,
            );
            ExitCode::SUCCESS
        }
        Err(error) => failure(&error.to_string()),
    }
}

fn owner_retain_presentation(
    key: &str,
    mut args: impl Iterator<Item = std::ffi::OsString>,
) -> ExitCode {
    let (Some(id), Some(consent), Some(purpose), Some(first)) =
        (args.next(), args.next(), args.next(), args.next())
    else {
        return usage_error();
    };
    let (Some(delivery), Some(purpose)) =
        (id.to_str().and_then(positive_sqlite_id), purpose.to_str())
    else {
        return usage_error();
    };
    if consent != "--index-eligible" {
        return usage_error();
    }
    let settings = match existing_owner_state(std::iter::once(first).chain(args)) {
        Ok(settings) => settings,
        Err(error) => return failure(&error.to_string()),
    };
    let rendered_text = match read_experience_text() {
        Ok(text) => text,
        Err(message) => return failure(message),
    };
    let command = CanonicalCommand::RetainLocalPresentation {
        key: key.into(),
        delivery: DeliveryId(delivery),
        rendered_text,
        purpose: purpose.into(),
    };
    print_experience_receipt(
        open_owner_store(&settings).and_then(|mut store| store.commit(&command)),
    )
}

fn read_experience_text() -> Result<String, &'static str> {
    let mut text = String::new();
    if std::io::stdin()
        .lock()
        .take(64_001)
        .read_to_string(&mut text)
        .is_err()
        || text.len() > 64_000
        || text.trim().is_empty()
    {
        return Err("Expected nonempty UTF-8 experience text of at most 64000 bytes on stdin.");
    }
    Ok(text)
}

fn print_experience_receipt(result: Result<CommitOutcome, CommitError>) -> ExitCode {
    match result {
        Ok(outcome) => match (outcome.status, outcome.sequence) {
            (status @ (CommitStatus::Applied | CommitStatus::Duplicate), Some(sequence)) => {
                let status = if status == CommitStatus::Applied {
                    "applied"
                } else {
                    "duplicate"
                };
                println!("status={status}\nsequence={sequence}");
                ExitCode::SUCCESS
            }
            _ => failure("Canonical write did not return a durable receipt."),
        },
        Err(error) => failure(&error.to_string()),
    }
}

fn owner_bind_memory(bank: &str, mut args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
    let Some(first) = args.next() else {
        return usage_error();
    };
    let settings = match existing_owner_state(std::iter::once(first).chain(args)) {
        Ok(settings) => settings,
        Err(error) => return failure(&error.to_string()),
    };
    if settings
        .config
        .memory
        .hindsight_bank_id()
        .is_some_and(|id| id != bank)
    {
        return failure("The requested bank does not match the configured bank.");
    }
    let bind = |mut store: SqliteStore| {
        if let Some(current) = store.local_memory_binding()? {
            if current.bank != bank {
                return Err(CommitError::IdempotencyConflict);
            }
            return Ok(current.revision);
        }
        let binding = MemoryBinding {
            bank: bank.into(),
            conversation: None,
            revision: 1,
        };
        store.bind_memory(&binding)?;
        Ok(binding.revision)
    };
    match open_owner_store(&settings).and_then(bind) {
        Ok(revision) => {
            println!("status=bound\nrevision={revision}");
            ExitCode::SUCCESS
        }
        Err(error) => failure(&error.to_string()),
    }
}

fn owner_belief(mut args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
    let (Some(operation), Some(id), Some(reference), Some(first)) =
        (args.next(), args.next(), args.next(), args.next())
    else {
        return usage_error();
    };
    let Some(id) = id
        .to_str()
        .filter(|id| aelia_domain::valid_perception_id(id))
    else {
        return usage_error();
    };
    let Some(reference) = reference.to_str().and_then(positive_sqlite_id) else {
        return usage_error();
    };
    let status = match operation.to_str() {
        Some("adopt") => "adopted",
        Some("retract") => "retracted",
        _ => return usage_error(),
    };
    let settings = match existing_owner_state(std::iter::once(first).chain(args)) {
        Ok(settings) => settings,
        Err(error) => return failure(&error.to_string()),
    };
    let change = |mut store: SqliteStore| {
        let binding = store
            .local_memory_binding()?
            .ok_or(CommitError::InvalidInput)?;
        if settings
            .config
            .memory
            .hindsight_bank_id()
            .is_some_and(|id| id != binding.bank)
        {
            return Err(CommitError::InvalidInput);
        }
        let now = now_ms();
        if status == "adopted" {
            store.adopt_local_report(&binding, id, reference, now)
        } else {
            let (expected_state, expected_identity) = store.current_revisions()?;
            store.revise_belief(BeliefChange {
                binding: &binding,
                id,
                expected_revision: reference,
                expected_state,
                expected_identity,
                attempt: None,
                now_ms: now,
                update: BeliefUpdate::Retract,
                max_bytes: 16_384,
            })
        }
    };
    match open_owner_store(&settings).and_then(change) {
        Ok(revision) => {
            println!(
                "status={status}\nrevision={}\nsequence={}",
                revision.revision, revision.event_sequence
            );
            ExitCode::SUCCESS
        }
        Err(error) => failure(&error.to_string()),
    }
}

fn positive_sqlite_id(input: &str) -> Option<u64> {
    let id = input.parse::<u64>().ok()?;
    (1..=i64::MAX as u64).contains(&id).then_some(id)
}

fn existing_owner_state(
    args: impl Iterator<Item = std::ffi::OsString>,
) -> Result<InitSettings, Box<dyn std::error::Error>> {
    let settings = InitSettings::load(args)?;
    let (entity, _) = SqliteStore::inspect_existing(&settings.state_dir)?;
    if entity != settings.entity {
        return Err(CommitError::EntityMismatch.into());
    }
    Ok(settings)
}

fn open_owner_store(settings: &InitSettings) -> Result<SqliteStore, CommitError> {
    let store = SqliteStore::open_with_storage(
        &settings.state_dir,
        &settings.entity,
        settings.config.storage,
    )?;
    store.storage_health()?;
    if store.controller_paused()? {
        return Err(CommitError::Busy);
    }
    Ok(store)
}

fn checkpoint(mut args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
    let first = args.next();
    let retained = first
        .as_deref()
        .is_some_and(|value| value == "--retained-local");
    let source = if retained { args.next() } else { first };
    let (Some(source), Some(destination), None) = (source, args.next(), args.next()) else {
        return usage_error();
    };
    let (source, destination) = (Path::new(&source), Path::new(&destination));
    if !source.is_absolute() || !destination.is_absolute() {
        return usage_error();
    }
    let result = SqliteStore::inspect_existing(source)
        .and_then(|(entity, _)| SqliteStore::open(source, &entity));
    let mut store = match result {
        Ok(store) => store,
        Err(error) => return failure(&error.to_string()),
    };
    let result = if retained {
        store.create_retained_checkpoint(destination)
    } else {
        store.create_checkpoint(destination)
    };
    match result {
        Ok(manifest) => {
            println!("checkpoint_sequence={}", manifest.sequence);
            ExitCode::SUCCESS
        }
        Err(error) => failure(&format!("checkpoint refused: {error:?}")),
    }
}

fn restore(mut args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
    let first = args.next();
    let (ledger, source) = if first
        .as_deref()
        .is_some_and(|value| value == "--ledger-from")
    {
        let Some(ledger) = args.next() else {
            return usage_error();
        };
        (Some(ledger), args.next())
    } else {
        (None, first)
    };
    let (Some(source), Some(destination), None) = (source, args.next(), args.next()) else {
        return usage_error();
    };
    let (source, destination) = (Path::new(&source), Path::new(&destination));
    let ledger = ledger.as_deref().map(Path::new);
    if !source.is_absolute()
        || !destination.is_absolute()
        || ledger.is_some_and(|path| !path.is_absolute())
    {
        return usage_error();
    }
    let result = match ledger {
        Some(path) => SqliteStore::inspect_existing(path)
            .and_then(|(entity, _)| SqliteStore::open(path, &entity))
            .map_err(aelia_infra::storage::RestoreError::from)
            .and_then(|mut authority| authority.restore_retained_checkpoint(source, destination))
            .map(|report| report.sequence),
        None => SqliteStore::restore_to_directory(source, destination, None)
            .map(|manifest| manifest.sequence),
    };
    match result {
        Ok(sequence) => {
            println!("restored_sequence={sequence}");
            ExitCode::SUCCESS
        }
        Err(error) => failure(&format!("restore refused: {error:?}")),
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn usage_error() -> ExitCode {
    eprintln!("Unrecognized arguments. Run aelia --help for usage.");
    ExitCode::from(2)
}

fn failure(message: &str) -> ExitCode {
    eprintln!("{message}");
    ExitCode::FAILURE
}

fn help() -> ExitCode {
    println!(
        "AELIA runtime\n\nUsage: aelia [--help | --version]\n       aelia init <absolute-state-dir> [entity-id]\n       aelia init --config <file> [--state-dir <absolute-state-dir>] [--entity-id <id>] [--config-key <dotted.path> <value>]\n       aelia status <absolute-state-dir>\n       aelia local-text <speaker> <addressed-entity> <text>\n       aelia local-text --state-dir <absolute-state-dir> <speaker> <addressed-entity> <text>\n       aelia local-text --config <file> [--state-dir <absolute-state-dir>] <speaker> <addressed-entity> <text>\n       aelia chat [--jsonl] <absolute-state-dir>\n       aelia chat [--jsonl] --config <file> [--state-dir <absolute-state-dir>]\n       aelia serve --config <file> [--state-dir <absolute-state-dir>]\n       aelia checkpoint [--retained-local] <absolute-state-dir> <new-absolute-dir>\n       aelia restore [--ledger-from <absolute-authority-state-dir>] <absolute-checkpoint-dir> <new-absolute-state-dir>"
    );
    println!(
        "       aelia memory export --retained-local <absolute-state-dir> [entity-id] > package.json\n       aelia memory import --ledger-from <absolute-authority-state-dir> <absolute-target-state-dir> [entity-id] < package.json"
    );
    println!(
        "       aelia memory retain <key> --index-eligible <absolute-state-dir> [entity-id] < text"
    );
    println!(
        "       aelia memory retain-presentation <key> <delivery-id> --index-eligible <purpose> <absolute-state-dir> [entity-id] < exact-rendered-text"
    );
    println!(
        "       aelia memory correct <key> <source-sequence> <absolute-state-dir> [entity-id] < text"
    );
    println!("       aelia memory bind <bank-id> <absolute-state-dir> [entity-id]");
    println!(
        "       aelia belief adopt <belief-id> <source-sequence> <absolute-state-dir> [entity-id]"
    );
    println!(
        "       aelia belief retract <belief-id> <belief-revision> <absolute-state-dir> [entity-id]"
    );
    println!(
        "       For memory and belief commands, the state and entity may instead be selected with init-style flags."
    );
    #[cfg(unix)]
    println!("       aelia control <pause|resume|stop|status> <absolute-state-dir>");
    #[cfg(unix)]
    println!("       aelia control cancel <absolute-state-dir> <task-id>");
    #[cfg(unix)]
    println!("       aelia control review-goal <absolute-state-dir> <goal-id>");
    ExitCode::SUCCESS
}
