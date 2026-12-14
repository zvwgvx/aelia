#![forbid(unsafe_code)]

use aelia::runtime::{Engine, EngineRequest, LocalTextInput, Runtime};
use aelia_domain::EntityId;
use aelia_infra::storage::{CanonicalWriter, SqliteStore};
use std::{env, path::Path, process::ExitCode};

mod settings;
use settings::InitSettings;

fn main() -> ExitCode {
    let mut args = env::args_os().skip(1);
    match args.next() {
        None => help(),
        Some(flag) if flag == "init" => match InitSettings::load(args) {
            Ok(settings) => match CanonicalWriter::start(&settings.state_dir, &settings.entity, 16)
            {
                Ok(_writer) => {
                    println!("entity={}", settings.entity.as_str());
                    ExitCode::SUCCESS
                }
                Err(error) => failure(&error.to_string()),
            },
            Err(message) => failure(message),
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
        Some(flag) if flag == "local-text" => {
            let (Some(speaker), Some(destination), Some(text), None) =
                (args.next(), args.next(), args.next(), args.next())
            else {
                return usage_error();
            };
            let (Some(speaker), Some(destination), Some(text)) =
                (speaker.to_str(), destination.to_str(), text.to_str())
            else {
                return usage_error();
            };
            if speaker.trim().is_empty() || destination.trim().is_empty() {
                return usage_error();
            }
            let mut runtime = Runtime::new(EntityId::new("aelia"), DisabledEngine);
            let turn = runtime.handle_text(LocalTextInput::group(speaker, Some(destination), text));
            println!("{}", turn.decision.outcome.as_str());
            if let Some(output) = turn.local_output {
                println!("{output}");
            }
            if let Some(error) = turn.engine_error {
                eprintln!("{error}");
                return ExitCode::FAILURE;
            }
            ExitCode::SUCCESS
        }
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
        "AELIA runtime\n\nUsage: aelia [--help | --version]\n       aelia init <absolute-state-dir> [entity-id]\n       aelia init --config <file> [--state-dir <absolute-state-dir>] [--entity-id <id>]\n       aelia status <absolute-state-dir>\n       aelia local-text <speaker> <addressed-entity> <text>"
    );
    ExitCode::SUCCESS
}

struct DisabledEngine;
impl Engine for DisabledEngine {
    fn execute(&mut self, _request: EngineRequest) -> Result<Option<String>, String> {
        Err("Reasoning is unavailable: no production engine is configured.".into())
    }
}
