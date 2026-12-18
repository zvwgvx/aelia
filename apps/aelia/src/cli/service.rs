use super::{failure, usage_error};
use aelia::runtime::{
    composition::compose_runtime,
    ipc::{chat as local_chat, control as serve_control},
};
#[cfg(target_os = "macos")]
use aelia::settings::owner_root;
use aelia::settings::{client_state, runtime_settings};
#[cfg(target_os = "macos")]
use std::env;
use std::{
    io::Write,
    path::Path,
    process::ExitCode,
    time::{Duration, Instant},
};

#[cfg(unix)]
pub(super) fn serve(args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
    let settings = match runtime_settings(args) {
        Ok(settings) => settings,
        Err(error) => return failure(&error.to_string()),
    };
    let (gateway, clock, features, _llm) = match compose_runtime(&settings) {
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
    let signals = match tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .enable_time()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => return failure(&format!("Could not start shutdown monitor: {error}")),
    };
    let (mut term, mut interrupt) = {
        use tokio::signal::unix::{SignalKind, signal};
        let _enter = signals.enter();
        match (
            signal(SignalKind::terminate()),
            signal(SignalKind::interrupt()),
        ) {
            (Ok(term), Ok(interrupt)) => (term, interrupt),
            _ => return failure("Could not register graceful shutdown signals."),
        }
    };
    let (control, runner) = match gateway.start(move || clock.now(), |_, _| {}) {
        Ok(runtime) => runtime,
        Err(_) => return failure("Could not start the runtime coordinator."),
    };
    let sockets = (|| {
        let chat = local_chat::Endpoint::start(
            &settings.state_dir,
            control.clone(),
            settings.entity.as_str().into(),
        )?;
        let commands = serve_control::Endpoint::start(&settings.state_dir, control.clone())?;
        Ok::<_, std::io::Error>((commands, chat))
    })();
    let (commands, chat) = match sockets {
        Ok(sockets) => sockets,
        Err(error) => {
            let _ = control.drain(Instant::now() + Duration::from_millis(500));
            drop(control);
            let _ = runner.join();
            return failure(&format!(
                "Could not bind the private service sockets: {error}"
            ));
        }
    };
    println!("lifecycle={health}\nreasoning={reasoning}\nperception=local-ipc\nmemory={memory}");
    let _ = std::io::stdout().flush();
    signals.block_on(async {
        let mut shutdown = false;
        while !runner.is_finished() {
            shutdown |= std::future::poll_fn(|cx| {
                let signalled = term.poll_recv(cx).is_ready() || interrupt.poll_recv(cx).is_ready();
                std::task::Poll::Ready(signalled)
            })
            .await;
            if shutdown
                && control
                    .drain(Instant::now() + Duration::from_millis(500))
                    .is_ok()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    });
    let result = runner.join();
    drop(chat);
    drop(commands);
    match result {
        Ok(_) => ExitCode::SUCCESS,
        Err(_) => failure("Runtime coordinator stopped unexpectedly."),
    }
}

#[cfg(unix)]
pub(super) fn local_control(mut args: impl Iterator<Item = std::ffi::OsString>) -> ExitCode {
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
    request_control(state_dir, operation)
}

#[cfg(unix)]
pub(super) fn service_control(
    args: impl Iterator<Item = std::ffi::OsString>,
    operation: serve_control::Operation<'_>,
) -> ExitCode {
    match client_state(args) {
        Ok(state) => request_control(&state, operation),
        Err(error) => failure(&error.to_string()),
    }
}

#[cfg(target_os = "macos")]
pub(super) fn managed_service(
    restart: bool,
    mut args: impl Iterator<Item = std::ffi::OsString>,
) -> ExitCode {
    if args.next().is_some() {
        return usage_error();
    }
    let result = (|| -> Result<(), Box<dyn std::error::Error>> {
        use serve_control::Operation;
        use std::process::Command;
        const LABEL: &str = "org.local.aelia";
        let home = env::var_os("HOME").ok_or("HOME is not configured.")?;
        if env::var_os("AELIA_OWNER_HOME").is_some() || env::var_os("AELIA_STATE_DIR").is_some() {
            return Err("Managed commands target the installed owner service; unset AELIA_OWNER_HOME and AELIA_STATE_DIR, or run serve with explicit settings.".into());
        }
        let plist = Path::new(&home).join("Library/LaunchAgents/org.local.aelia.plist");
        if !plist.is_file() {
            return Err("The macOS AELIA LaunchAgent is not installed.".into());
        }
        let uid = rustix::process::geteuid().as_raw();
        let domain = format!("gui/{uid}");
        let target = format!("{domain}/{LABEL}");
        let state = owner_root().join("state");
        let run = |args: &[&std::ffi::OsStr]| Command::new("/bin/launchctl").args(args).output();
        if restart {
            match serve_control::request(&state, Operation::Stop) {
                Ok(_) => wait_for_service_stop(&state)?,
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::ConnectionRefused
                    ) => {}
                Err(error) => return Err(error.into()),
            }
        }
        if !run(&["print".as_ref(), target.as_ref()])?.status.success() {
            let boot = run(&["bootstrap".as_ref(), domain.as_ref(), plist.as_os_str()])?;
            if !boot.status.success() {
                return Err(format!(
                    "launchctl bootstrap failed: {}",
                    String::from_utf8_lossy(&boot.stderr).trim()
                )
                .into());
            }
        }
        if serve_control::request(&state, Operation::Status).is_err() {
            let kick = run(&["kickstart".as_ref(), target.as_ref()])?;
            if !kick.status.success() {
                return Err(format!(
                    "launchctl kickstart failed: {}",
                    String::from_utf8_lossy(&kick.stderr).trim()
                )
                .into());
            }
        }
        let until = Instant::now() + Duration::from_secs(5);
        while Instant::now() < until {
            if let Ok(Some(status)) = serve_control::request(&state, Operation::Status) {
                print!("{status}");
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        Err("AELIA Service did not become ready; inspect the private service log.".into())
    })();
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => failure(&error.to_string()),
    }
}

#[cfg(unix)]
fn wait_for_service_stop(state: &Path) -> std::io::Result<()> {
    let socket = state.join("control.sock");
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        match socket.symlink_metadata() {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
            Ok(_) if Instant::now() >= until => {
                return Err(std::io::Error::other(
                    "AELIA Service has not finished stopping; inspect status before restarting.",
                ));
            }
            Ok(_) => std::thread::sleep(Duration::from_millis(25)),
        }
    }
}

#[cfg(unix)]
fn request_control(state_dir: &Path, operation: serve_control::Operation<'_>) -> ExitCode {
    use serve_control::Operation;
    match serve_control::request(state_dir, operation) {
        Ok(Some(result)) => {
            print!("{result}");
            ExitCode::SUCCESS
        }
        Ok(None) if matches!(operation, Operation::Stop) => {
            match wait_for_service_stop(state_dir) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => failure(&error.to_string()),
            }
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
