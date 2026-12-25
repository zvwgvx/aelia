mod conversation;
mod owner;
#[cfg(unix)]
mod service;

#[cfg(unix)]
use aelia::runtime::ipc::control;
use aelia::settings::InitSettings;
use aelia_infra::storage::{CanonicalWriter, SqliteStore};
#[cfg(unix)]
use conversation::chat;
use conversation::local_text;
use owner::{checkpoint, owner_belief, owner_memory, restore};
#[cfg(target_os = "macos")]
use service::managed_service;
#[cfg(unix)]
use service::{local_control, serve, service_control};
use std::{env, path::Path, process::ExitCode};

pub(super) fn run() -> ExitCode {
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
        Some(flag) if flag == "inspect" => match (args.next(), args.next()) {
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
        #[cfg(unix)]
        Some(flag) if flag == "chat" => chat(args),
        #[cfg(unix)]
        Some(flag) if flag == "serve" => serve(args),
        #[cfg(unix)]
        Some(flag) if flag == "status" => service_control(args, control::Operation::Status),
        #[cfg(unix)]
        Some(flag) if flag == "stop" => service_control(args, control::Operation::Stop),
        #[cfg(target_os = "macos")]
        Some(flag) if flag == "start" || flag == "restart" => {
            managed_service(flag == "restart", args)
        }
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
        "AELIA runtime\n\nUsage: aelia [--help | --version]\n       aelia init <absolute-state-dir> [entity-id]\n       aelia init --config <file> [--state-dir <absolute-state-dir>] [--entity-id <id>] [--config-key <dotted.path> <value>]\n       aelia inspect <absolute-state-dir>\n       aelia local-text <speaker> <addressed-entity> <text>\n       aelia local-text --state-dir <absolute-state-dir> <speaker> <addressed-entity> <text>\n       aelia local-text --config <file> [--state-dir <absolute-state-dir>] <speaker> <addressed-entity> <text>\n       aelia checkpoint [--retained-local] <absolute-state-dir> <new-absolute-dir>\n       aelia restore [--ledger-from <absolute-authority-state-dir>] <absolute-checkpoint-dir> <new-absolute-state-dir>"
    );
    println!(
        "       aelia memory export --retained-local <absolute-state-dir> [entity-id] > package.json\n       aelia memory export --retained-scope <bank> --config <file> > package.json\n       aelia memory import --ledger-from <absolute-authority-state-dir> <absolute-target-state-dir> [entity-id] < package.json\n       aelia memory import --ledger-from <absolute-authority-state-dir> --retained-scope <bank> --config <target-file> < package.json"
    );
    println!("       aelia memory reflect --config <file> < question.txt");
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
        "       aelia memory bind-scope <bank-id> <conversation> <group|peer:ID> --config <file>\n       aelia memory retain-scope <key> <bank-id> <speaker> --index-eligible --config <file> < report\n       aelia memory retain-scope-presentation <key> <bank-id> <delivery-id> --index-eligible <purpose> --config <file> < exact-rendered-text\n       aelia memory correct-scope <key> <bank-id> <source-sequence> --config <file> < correction\n       aelia memory reflect-scope <bank-id> --config <file> < question.txt"
    );
    println!(
        "       aelia belief adopt <belief-id> <source-sequence> <absolute-state-dir> [entity-id]"
    );
    println!(
        "       aelia belief retract <belief-id> <belief-revision> <absolute-state-dir> [entity-id]"
    );
    println!(
        "       aelia belief review-scope <belief-id> <bank-id> <expected-revision> <source-sequence> --config <file>\n       aelia belief contest-scope <belief-id> <bank-id> <expected-revision> <counter-source-sequence> --config <file>\n       aelia belief retract-scope <belief-id> <bank-id> <expected-revision> --config <file>"
    );
    println!(
        "       For memory and belief commands, the state and entity may instead be selected with init-style flags."
    );
    #[cfg(unix)]
    println!(
        "       aelia serve [--config <file>] [--state-dir <absolute-state-dir>]\n       aelia chat [--jsonl [--nonconfidential]] [--state-dir <absolute-state-dir>]\n       aelia status [--state-dir <absolute-state-dir>]\n       aelia stop [--state-dir <absolute-state-dir>]"
    );
    #[cfg(target_os = "macos")]
    println!("       aelia start | aelia restart   (installed macOS LaunchAgent)");
    #[cfg(unix)]
    println!("       aelia control <pause|resume|stop|status> <absolute-state-dir>");
    #[cfg(unix)]
    println!("       aelia control cancel <absolute-state-dir> <task-id>");
    #[cfg(unix)]
    println!("       aelia control review-goal <absolute-state-dir> <goal-id>");
    ExitCode::SUCCESS
}
