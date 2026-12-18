use super::{failure, usage_error};
use aelia::runtime::{
    clock::now_ms,
    controller::{Controller, ControllerConfig, ControllerError, DisabledEngine, IngestOutcome},
};
#[cfg(unix)]
use aelia::{runtime::ipc::chat as local_chat, settings::client_state};
use aelia_domain::EntityId;
use aelia_infra::storage::SqliteStore;
#[cfg(unix)]
use std::path::Path;
use std::{env, process::ExitCode};

/// Both forms use the Controller; omitting --state-dir keeps the store in memory.
pub(super) fn local_text(args: &mut std::iter::Skip<std::env::ArgsOs>) -> ExitCode {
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
                #[cfg(unix)]
                {
                    let state = match client_state(settings_args.into_iter()) {
                        Ok(state) => state,
                        Err(error) => return failure(&error.to_string()),
                    };
                    return run_configured_local_turn(&state, speaker, addressed, text);
                }
                #[cfg(not(unix))]
                return failure("Local service clients require Unix sockets.");
            }
        }
    }
}

#[cfg(unix)]
pub(super) fn chat(args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
    let mut args = args.peekable();
    let mode = if args.peek().is_some_and(|arg| arg == "--jsonl") {
        args.next();
        local_chat::Mode::Jsonl
    } else {
        local_chat::Mode::Text
    };
    let nonconfidential = matches!(mode, local_chat::Mode::Jsonl)
        && args.peek().is_some_and(|arg| arg == "--nonconfidential");
    if nonconfidential {
        args.next();
    }
    let state = match client_state(args) {
        Ok(state) => state,
        Err(error) => return failure(&error.to_string()),
    };
    match local_chat::interactive(&state, mode, nonconfidential) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => failure(&error.to_string()),
    }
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

#[cfg(unix)]
fn run_configured_local_turn(state: &Path, speaker: &str, addressed: &str, text: &str) -> ExitCode {
    let input = local_chat::Input {
        speaker: speaker.into(),
        addressed: Some(addressed.into()),
        text: text.into(),
        topology: None,
    };
    match local_chat::one_turn(state, input) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => failure(&error.to_string()),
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
