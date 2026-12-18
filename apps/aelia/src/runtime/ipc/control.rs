#[cfg(unix)]
mod unix {
    use crate::runtime::perception::GatewayControl;
    use aelia_core::observability::RuntimeStatus;
    use aelia_domain::{TaskId, TaskState};
    use std::{
        fs,
        io::{self, Read, Write},
        os::unix::{
            fs::{FileTypeExt, MetadataExt, PermissionsExt},
            net::{UnixListener, UnixStream},
        },
        path::{Path, PathBuf},
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
            mpsc::RecvTimeoutError,
        },
        thread,
        time::{Duration, Instant},
    };

    const CONTROL_WAIT: Duration = Duration::from_millis(500);

    #[derive(Clone, Copy)]
    pub enum Operation<'a> {
        Status,
        Cancel(TaskId),
        ReviewGoal(&'a str),
        Pause,
        Resume,
        Stop,
    }

    pub fn parse_task_id(input: &str) -> Option<TaskId> {
        let id = input.parse::<u64>().ok()?;
        task_id(id)
    }

    fn task_id(id: u64) -> Option<TaskId> {
        (1..=i64::MAX as u64).contains(&id).then_some(TaskId(id))
    }

    pub struct Endpoint {
        _socket: PrivateSocket,
        worker: Option<thread::JoinHandle<()>>,
        stop: Arc<AtomicBool>,
    }

    pub struct PrivateSocket {
        path: PathBuf,
        identity: (u64, u64),
    }

    pub fn bind_private(state_dir: &Path, name: &str) -> io::Result<(PrivateSocket, UnixListener)> {
        let path = socket_path(state_dir, name)?;
        match fs::symlink_metadata(&path) {
            Ok(meta) if meta.file_type().is_socket() && meta.permissions().mode() & 0o077 == 0 => {
                match UnixStream::connect(&path) {
                    Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {
                        fs::remove_file(&path)?
                    }
                    Ok(_) => return Err(io::ErrorKind::AddrInUse.into()),
                    Err(error) => return Err(error),
                }
            }
            Ok(_) => return Err(io::ErrorKind::AlreadyExists.into()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let listener = UnixListener::bind(&path)?;
        let meta = fs::symlink_metadata(&path)?;
        let socket = PrivateSocket {
            path,
            identity: (meta.dev(), meta.ino()),
        };
        fs::set_permissions(&socket.path, fs::Permissions::from_mode(0o600))?;
        listener.set_nonblocking(true)?;
        Ok((socket, listener))
    }

    impl Endpoint {
        pub fn start(state_dir: &Path, control: GatewayControl) -> io::Result<Self> {
            let (socket, listener) = bind_private(state_dir, "control.sock")?;
            let mut endpoint = Self {
                _socket: socket,
                worker: None,
                stop: Arc::new(AtomicBool::new(false)),
            };
            let exit = Arc::clone(&endpoint.stop);
            endpoint.worker = Some(
                thread::Builder::new()
                    .name("aelia-local-control".into())
                    .spawn(move || {
                        while !exit.load(Ordering::Acquire) {
                            let (mut stream, _) = match listener.accept() {
                                Ok(accepted) => accepted,
                                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                                    thread::sleep(Duration::from_millis(12));
                                    continue;
                                }
                                Err(_) => break,
                            };
                            let _ = respond(&mut stream, &control);
                        }
                    })?,
            );
            Ok(endpoint)
        }
    }

    impl Drop for Endpoint {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Release);
            if let Some(worker) = self.worker.take() {
                let _ = worker.join();
            }
        }
    }

    impl Drop for PrivateSocket {
        fn drop(&mut self) {
            if fs::symlink_metadata(&self.path).is_ok_and(|meta| {
                meta.file_type().is_socket() && (meta.dev(), meta.ino()) == self.identity
            }) {
                let _ = fs::remove_file(&self.path);
            }
        }
    }

    pub fn socket_path(state_dir: &Path, name: &str) -> io::Result<PathBuf> {
        let directory = fs::symlink_metadata(state_dir)?;
        if !directory.is_dir()
            || directory.permissions().mode() & 0o077 != 0
            || directory.uid() != rustix::process::geteuid().as_raw()
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(fs::canonicalize(state_dir)?.join(name))
    }

    pub fn connect_private(state_dir: &Path, name: &str) -> io::Result<UnixStream> {
        let path = socket_path(state_dir, name)?;
        let meta = fs::symlink_metadata(&path)?;
        let directory = fs::metadata(state_dir)?;
        if !meta.file_type().is_socket()
            || meta.permissions().mode() & 0o077 != 0
            || meta.uid() != directory.uid()
        {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        UnixStream::connect(path)
    }

    fn respond(stream: &mut UnixStream, control: &GatewayControl) -> io::Result<()> {
        stream.set_read_timeout(Some(Duration::from_millis(200)))?;
        stream.set_write_timeout(Some(Duration::from_millis(200)))?;
        let mut command = [0u8; 1];
        stream.read_exact(&mut command)?;
        if command[0] == b'S' {
            if let Some(status) = control
                .status()
                .ok()
                .and_then(|reply| reply.recv_timeout(CONTROL_WAIT).ok())
            {
                return writeln!(stream, "{}", status_json(status));
            }
            return Ok(());
        }
        let response = match command[0] {
            b'C' => {
                let mut bytes = [0u8; 8];
                stream.read_exact(&mut bytes)?;
                match task_id(u64::from_be_bytes(bytes))
                    .and_then(|task| control.cancel_task(task).ok())
                {
                    Some(reply) => match reply.recv_timeout(CONTROL_WAIT) {
                        Ok(Ok(TaskState::Cancelled)) => "cancelled\n",
                        Ok(Ok(TaskState::Interrupted)) => "interrupted\n",
                        Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => {
                            "uncertain\n"
                        }
                        _ => "refused\n",
                    },
                    None => "refused\n",
                }
            }
            b'G' => {
                let mut length = [0u8; 1];
                stream.read_exact(&mut length)?;
                let mut goal = [0u8; 128];
                let Some(goal) = goal.get_mut(..usize::from(length[0])) else {
                    return stream.write_all(b"refused\n");
                };
                stream.read_exact(goal)?;
                match std::str::from_utf8(goal)
                    .ok()
                    .and_then(|goal| control.propose_local_goal_review(goal).ok())
                {
                    Some(reply) => match reply.recv_timeout(CONTROL_WAIT) {
                        Ok(Ok(())) => "proposed\n",
                        Ok(Err(_)) => "refused\n",
                        Err(_) => "uncertain\n",
                    },
                    None => "refused\n",
                }
            }
            operation => {
                let succeeded = match operation {
                    b'P' => control
                        .pause()
                        .ok()
                        .and_then(|reply| reply.recv_timeout(CONTROL_WAIT).ok())
                        .is_some_and(|reply| reply.is_ok()),
                    b'R' => control
                        .resume()
                        .ok()
                        .and_then(|reply| reply.recv_timeout(CONTROL_WAIT).ok())
                        .is_some_and(|reply| reply.is_ok()),
                    b'D' => control.drain(Instant::now() + CONTROL_WAIT).is_ok(),
                    _ => false,
                };
                if succeeded { "ok\n" } else { "refused\n" }
            }
        };
        stream.write_all(response.as_bytes())
    }

    fn status_json(status: RuntimeStatus) -> String {
        serde_json::json!({
            "pid": std::process::id(),
            "lifecycle": status.lifecycle.as_str(),
            "local_admission": status.local_admission,
            "reasoning_admission": status.reasoning_admission,
            "canonical": status.canonical.map(|metrics| serde_json::json!({
                "sequence": metrics.sequence, "state_revision": metrics.state_revision,
                "identity_revision": metrics.identity_revision, "pending_jobs": metrics.pending_jobs,
                "leased_jobs": metrics.leased_jobs, "uncertain_jobs": metrics.uncertain_jobs,
                "dead_letter_jobs": metrics.dead_letter_jobs, "uncertain_deliveries": metrics.uncertain_deliveries,
            })),
            "storage": status.storage.map(|usage| serde_json::json!({
                "records": usage.records, "bytes": usage.bytes,
                "free_bytes": usage.free_bytes, "throttled": usage.throttled,
            })),
            "engine_usage": status.engine_usage.map(|usage| serde_json::json!({
                "settled_attempts": usage.engine_attempts, "unknown_attempts": usage.unknown_usage_attempts,
                "known_tokens": usage.known_tokens,
            })),
            "memory": status.memory.map(|memory| serde_json::json!({
                "queued_retains": memory.queued_retains,
                "leased_retains": memory.leased_retains,
                "retrying_retains": memory.retrying_retains,
                "oldest_active_retain_age_ms": memory.oldest_active_retain_age_ms,
                "delete_backlog": memory.delete_backlog,
                "uncertain_jobs": memory.uncertain_jobs,
                "dead_letter_jobs": memory.dead_letter_jobs,
                "current_projections": memory.current_projections,
                "latest_current_source_sequence": memory.latest_current_source_sequence,
                "last_current_index_observation_age_ms": memory.last_current_index_observation_age_ms,
                "last_current_retain_settlement_lag_ms": memory.last_current_retain_settlement_lag_ms,
                "projections_quarantined": memory.projections_quarantined,
            })),
            "cognition": status.cognition.map(|cognition| serde_json::json!({
                "valence": cognition.valence, "arousal": cognition.arousal,
                "focus_salience": cognition.focus_salience, "tracked_topics": cognition.tracked_topics,
                "scheduler": {
                    "last_formed_at_ms": cognition.scheduler.last_formed_at,
                    "quota_remaining": cognition.scheduler.quota_remaining,
                    "depth": cognition.scheduler.depth,
                    "window_started_at_ms": cognition.scheduler.window_started_at,
                },
            })),
            "last_decision": status.last_decision.map(|decision| serde_json::json!({
                "event_sequence": decision.event_sequence,
                "outcome": decision.outcome.as_str(), "reason": decision.reason,
            })),
            "goal_review_due": status.goal_review_due,
            "queued_platform_bytes": status.queued_platform_bytes,
            "platform_terminal": status.platform_terminal, "platform_refused": status.platform_refused,
            "local_accepted": status.local_accepted, "local_refused": status.local_refused,
            "replies_inflight": status.replies_inflight, "reply_failures": status.reply_failures,
            "engine_inflight": status.engine_inflight,
            "engine_active_task": status.engine_active_task.map(|id| id.0),
            "memory_inflight": status.memory_inflight,
            "memory_settled": status.memory_settled, "memory_errors": status.memory_errors,
        }).to_string()
    }

    pub fn request(state_dir: &Path, operation: Operation<'_>) -> io::Result<Option<String>> {
        let mut stream = connect_private(state_dir, "control.sock")?;
        stream.set_read_timeout(Some(Duration::from_secs(1)))?;
        stream.set_write_timeout(Some(Duration::from_millis(200)))?;
        let command = match operation {
            Operation::Pause => b'P',
            Operation::Resume => b'R',
            Operation::Stop => b'D',
            Operation::Status => b'S',
            Operation::Cancel(_) => b'C',
            Operation::ReviewGoal(_) => b'G',
        };
        match operation {
            Operation::Cancel(task) => {
                let mut frame = [command; 9];
                frame[1..].copy_from_slice(&task.0.to_be_bytes());
                stream.write_all(&frame)?;
            }
            Operation::ReviewGoal(goal) => {
                if !(1..=128).contains(&goal.len()) {
                    return Err(io::ErrorKind::InvalidInput.into());
                }
                let mut frame = [0u8; 130];
                frame[0] = command;
                frame[1] = goal.len() as u8;
                frame[2..2 + goal.len()].copy_from_slice(goal.as_bytes());
                stream.write_all(&frame[..2 + goal.len()])?;
            }
            _ => stream.write_all(&[command])?,
        }
        let mut answer = String::new();
        let max = if matches!(operation, Operation::Status) {
            4_096
        } else {
            16
        };
        let read = stream.take(max + 1).read_to_string(&mut answer);
        if matches!(operation, Operation::Cancel(_) | Operation::ReviewGoal(_)) {
            return match (operation, read, answer.as_str()) {
                (Operation::Cancel(_), Ok(_), "cancelled\n" | "interrupted\n")
                | (Operation::ReviewGoal(_), Ok(_), "proposed\n") => Ok(Some(answer)),
                (_, Ok(_), "refused\n") => Err(io::ErrorKind::WouldBlock.into()),
                (operation, _, _) => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    match operation {
                        Operation::Cancel(_) => {
                            "Cancellation outcome is unknown; inspect runtime status before retrying."
                        }
                        _ => {
                            "Goal proposal outcome is unknown; do not retry with a different goal id."
                        }
                    },
                )),
            };
        }
        read?;
        match operation {
            Operation::Status if answer.len() <= max as usize && answer.ends_with('\n') => {
                Ok(Some(answer))
            }
            Operation::Status => Err(io::ErrorKind::InvalidData.into()),
            _ if answer == "ok\n" => Ok(None),
            _ => Err(io::ErrorKind::WouldBlock.into()),
        }
    }
}

#[cfg(unix)]
pub use unix::{
    Endpoint, Operation, PrivateSocket, bind_private, connect_private, parse_task_id, request,
};
