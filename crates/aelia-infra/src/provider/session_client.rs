use aelia_domain::{
    EngineCancelStatus, EngineHealth, EnginePort, EngineRequest, EngineResult, ProviderError,
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    sync::mpsc::{Receiver, RecvTimeoutError, channel},
    thread,
    time::{Duration, Instant},
};

#[derive(Clone, Debug)]
pub struct DshSessionConfig {
    pub command: String,
    pub args: Vec<String>,
    pub profile: String,
    pub home: PathBuf,
    pub cwd: PathBuf,
    pub provider: String,
    pub model: String,
    pub max_tokens: u32,
    pub request_timeout_ms: u64,
}

pub struct DshSessionClient {
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    lines: Receiver<String>,
    next_id: u64,
    healthy: bool,
    config: DshSessionConfig,
}

impl DshSessionClient {
    pub fn start(config: DshSessionConfig) -> Result<Self, ProviderError> {
        if config.command.trim().is_empty()
            || config.model.trim().is_empty()
            || config.provider.trim().is_empty()
            || config.max_tokens == 0
        {
            return Err(ProviderError::InvalidRequest);
        }
        std::fs::create_dir_all(&config.home).map_err(|_| ProviderError::Unavailable)?;
        std::fs::create_dir_all(&config.cwd).map_err(|_| ProviderError::Unavailable)?;
        let mut child = Command::new(&config.command)
            .args(&config.args)
            .current_dir(&config.cwd)
            .env("DSH_HOME", &config.home)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| ProviderError::Unavailable)?;
        let stdin = child.stdin.take().ok_or(ProviderError::Unavailable)?;
        let stdout = child.stdout.take().ok_or(ProviderError::Unavailable)?;
        let (sender, receiver) = channel::<String>();
        thread::spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {
                        if sender.send(line.clone()).is_err() {
                            break;
                        }
                    }
                }
            }
        });
        let mut client = Self {
            child: Some(child),
            stdin: Some(stdin),
            lines: receiver,
            next_id: 1,
            healthy: false,
            config,
        };
        client.initialize()?;
        client.healthy = true;
        Ok(client)
    }

    fn initialize(&mut self) -> Result<(), ProviderError> {
        let id = self.next_id();
        let cwd = self.config.cwd.to_string_lossy().into_owned();
        let _ = self.request(
            "initialize",
            json!({
                "cwd": cwd,
                "provider": self.config.provider,
                "model": self.config.model,
                "maxTokens": self.config.max_tokens,
            }),
            id,
        )?;
        Ok(())
    }

    fn request(&mut self, method: &str, params: Value, id: u64) -> Result<Value, ProviderError> {
        self.send(&json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))?;
        let deadline =
            Instant::now() + Duration::from_millis(self.config.request_timeout_ms.max(1));
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(ProviderError::Unavailable);
            }
            let line = match self.lines.recv_timeout(remaining) {
                Ok(line) => line,
                Err(RecvTimeoutError::Timeout) => return Err(ProviderError::Unavailable),
                Err(RecvTimeoutError::Disconnected) => return Err(ProviderError::Unavailable),
            };
            let Ok(value) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if value.get("id").and_then(Value::as_u64) != Some(id) {
                continue;
            }
            if let Some(error) = value.get("error") {
                let _ = error;
                return Err(ProviderError::Unavailable);
            }
            return Ok(value.get("result").cloned().unwrap_or(Value::Null));
        }
    }

    fn request_with_events(
        &mut self,
        method: &str,
        params: Value,
        request: &EngineRequest,
    ) -> Result<(Value, Vec<Value>), ProviderError> {
        let id = self.next_id();
        self.send(&json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))?;
        let deadline =
            Instant::now() + Duration::from_millis(self.config.request_timeout_ms.max(1));
        let mut response = None;
        let mut events = Vec::new();
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(ProviderError::Unavailable);
            }
            let line = match self.lines.recv_timeout(remaining) {
                Ok(line) => line,
                Err(RecvTimeoutError::Timeout) => return Err(ProviderError::Unavailable),
                Err(RecvTimeoutError::Disconnected) => return Err(ProviderError::Unavailable),
            };
            let Ok(value) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if value.get("method").and_then(Value::as_str) == Some("session.event") {
                if let Some(event) = value.pointer("/params/event") {
                    let sid = value.pointer("/params/sessionId").and_then(Value::as_str);
                    if sid == Some(request.session_id.as_str()) {
                        events.push(event.clone());
                    }
                }
                continue;
            }
            if value.get("method").and_then(Value::as_str) == Some("session.status")
                && value.pointer("/params/sessionId").and_then(Value::as_str)
                    == Some(request.session_id.as_str())
                && value.pointer("/params/status").and_then(Value::as_str) == Some("idle")
                && let Some(result) = response.take()
            {
                return Ok((result, events));
            }
            if value.get("id").and_then(Value::as_u64) != Some(id) {
                continue;
            }
            if value.get("error").is_some() {
                return Err(ProviderError::Unavailable);
            }
            response = Some(value.get("result").cloned().unwrap_or(Value::Null));
        }
    }

    fn send(&mut self, value: &Value) -> Result<(), ProviderError> {
        let stdin = self.stdin.as_mut().ok_or(ProviderError::Unavailable)?;
        stdin
            .write_all(value.to_string().as_bytes())
            .and_then(|_| stdin.write_all(b"\n"))
            .and_then(|_| stdin.flush())
            .map_err(|_| ProviderError::Unavailable)
    }
    fn next_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id = self.next_id.wrapping_add(1).max(1);
        id
    }

    fn shutdown(&mut self) {
        let id = self.next_id();
        if let Some(stdin) = self.stdin.as_mut() {
            let _ = writeln!(
                stdin,
                "{}",
                json!({"jsonrpc":"2.0","id":id,"method":"shutdown"})
            );
            let _ = stdin.flush();
        }
        self.stdin.take();
        if let Some(mut child) = self.child.take() {
            let start = Instant::now();
            loop {
                match child.try_wait() {
                    Ok(Some(_)) => break,
                    Ok(None) if start.elapsed() < Duration::from_millis(1_000) => {
                        thread::sleep(Duration::from_millis(20))
                    }
                    _ => {
                        let _ = child.kill();
                        let _ = child.wait();
                        break;
                    }
                }
            }
        }
    }
}

impl EnginePort for DshSessionClient {
    fn execute(&mut self, request: &EngineRequest) -> Result<EngineResult, ProviderError> {
        if !self.healthy
            || request.attempt.fence == 0
            || request.prompt.trim().is_empty()
            || request.session_id.trim().is_empty()
            || request.max_output_tokens == 0
        {
            return Err(ProviderError::InvalidRequest);
        }
        let (result, events) = self.request_with_events(
            "session/query",
            json!({
                "sessionId": request.session_id,
                "contentBlocks": [{"type":"text","text":request.prompt}],
            }),
            request,
        )?;
        if result.pointer("/kind").and_then(Value::as_str) != Some("prompt")
            || result
                .pointer("/messageId")
                .and_then(Value::as_str)
                .is_none()
        {
            return Ok(EngineResult::Uncertain {
                attempt: request.attempt,
                reason: "DSH session/query did not return a prompt receipt".into(),
            });
        }
        let _ = events.len();
        let mut finish_reason = None;
        let mut usage_tokens = None;
        for event in &events {
            if event.get("type").and_then(Value::as_str) == Some("turn/end") {
                finish_reason = event
                    .pointer("/data/reason/kind")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                usage_tokens = event
                    .pointer("/data/usage/totalTokens")
                    .and_then(Value::as_u64)
                    .or_else(|| {
                        event
                            .pointer("/data/usage/total_tokens")
                            .and_then(Value::as_u64)
                    });
            }
        }
        let mut text = String::new();
        for event in events.iter().rev() {
            if event.get("type").and_then(Value::as_str) == Some("assistant/message") {
                if let Some(blocks) = event
                    .pointer("/data/message/content")
                    .and_then(Value::as_array)
                {
                    for block in blocks {
                        if block.get("type").and_then(Value::as_str) == Some("text")
                            && let Some(part) = block.get("text").and_then(Value::as_str)
                        {
                            text.push_str(part);
                        }
                    }
                }
                break;
            }
        }
        if text.trim().is_empty() && finish_reason.as_deref() != Some("stop") {
            return Ok(EngineResult::Uncertain {
                attempt: request.attempt,
                reason: "DSH settled without assistant text".into(),
            });
        }
        Ok(EngineResult::Completed {
            attempt: request.attempt,
            text,
            finish_reason,
            usage_tokens,
        })
    }
    fn cancel(
        &mut self,
        _attempt: aelia_domain::AttemptRef,
    ) -> Result<EngineCancelStatus, ProviderError> {
        Ok(EngineCancelStatus::NoPerTurnCancel)
    }
    fn health(&self) -> Result<EngineHealth, ProviderError> {
        Ok(if self.healthy {
            EngineHealth::Ready
        } else {
            EngineHealth::Unavailable
        })
    }
}

impl Drop for DshSessionClient {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[allow(dead_code)]
fn _unused(_: &HashMap<String, String>, _: &PathBuf, _: &ChildStdout) {}
