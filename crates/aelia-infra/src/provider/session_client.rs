use aelia_domain::{
    EngineCancelStatus, EngineHealth, EnginePort, EngineRequest, EngineResult, MediationRequest,
    MediationSink, ProviderError,
};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    process::{Child, ChildStdin, Command, Stdio},
    sync::mpsc::{Receiver, RecvTimeoutError, channel},
    thread,
    time::{Duration, Instant},
};

#[derive(Clone, Debug)]
pub struct DshSessionConfig {
    pub command: String,
    pub args: Vec<String>,
    pub profile: String,
    /// Pinned profile overlay (e.g. `deploy/dsh/profile.patch.yml`). When
    /// set, `start()` appends `--profile <profile> --patch <path>`; when a
    /// profile is named without a patch, activation is refused (see
    /// `start`) because stock `sdk-minimal` advertises native shell tools.
    pub profile_patch: Option<PathBuf>,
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
    sink: Option<Box<dyn MediationSink>>,
}

/// Classification of a settled turn, mapped from the upstream
/// `turn/end.data.reason.kind` (`TurnEndReasonMap`, pinned
/// deepseek-harness v0.3.0-rc.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TurnOutcome {
    Completed,
    Aborted,
    Blocked,
    Error,
    MaxTokens,
    Interrupted,
    Forked,
}

/// Map an upstream `turn/end` reason kind to the client outcome. Known
/// kinds map 1:1; unknown kinds are `None` (caller treats as Uncertain —
/// never silently Completed).
fn turn_outcome(kind: &str) -> Option<TurnOutcome> {
    Some(match kind {
        "completed" => TurnOutcome::Completed,
        "aborted" => TurnOutcome::Aborted,
        "blocked" => TurnOutcome::Blocked,
        "error" => TurnOutcome::Error,
        "max-tokens" => TurnOutcome::MaxTokens,
        "interrupted" => TurnOutcome::Interrupted,
        "forked" => TurnOutcome::Forked,
        _ => return None,
    })
}

/// Wire `finish_reason` vocabulary exposed by `EngineResult`: only
/// `completed` collapses to `stop`-equivalent text; every other known
/// kind is reported verbatim so callers can distinguish it.
fn finish_reason_text(kind: &str) -> String {
    match kind {
        "completed" => "stop".to_owned(),
        other => other.to_owned(),
    }
}

/// Whether an inbound frame is a server→client JSON-RPC *request*
/// (carries both `id` and `method`). Routing such frames to the pending
/// response loop silently drops them today; they must fail closed.
fn is_server_request(value: &Value) -> bool {
    value.get("id").is_some() && value.get("method").is_some()
}

fn mediation_request(value: &Value) -> Option<MediationRequest> {
    let method = value.get("method").and_then(Value::as_str)?;
    if method != "approval/request" && method != "user-question/ask" {
        return None;
    }
    let params = value.get("params")?;
    Some(MediationRequest {
        kind: method.to_owned(),
        session_id: params
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        tool_name: params
            .get("toolName")
            .and_then(Value::as_str)
            .map(str::to_owned),
        call_id: params
            .get("callId")
            .and_then(Value::as_str)
            .map(str::to_owned),
        request_id: params
            .get("requestId")
            .and_then(Value::as_str)
            .map(str::to_owned),
        reason: params
            .get("reason")
            .and_then(Value::as_str)
            .map(str::to_owned),
    })
}

/// Inbox-receipt correlation (mirrors upstream `RunActivity` in
/// `sdk/client/src/api.ts`): `agent/inbox/spliced` with an inserted
/// message whose `id` equals the `session/query` `messageId`.
fn is_inbox_receipt(event: &Value, message_id: &str) -> bool {
    event.get("type").and_then(Value::as_str) == Some("agent/inbox/spliced")
        && event
            .pointer("/data/inserted")
            .and_then(Value::as_array)
            .is_some_and(|inserted| {
                inserted
                    .iter()
                    .any(|m| m.get("id").and_then(Value::as_str) == Some(message_id))
            })
}

impl DshSessionClient {
    pub fn start(config: DshSessionConfig) -> Result<Self, ProviderError> {
        if config.command.trim().is_empty()
            || config.model.trim().is_empty()
            || config.provider.trim().is_empty()
            || config.max_tokens == 0
            || config.profile.trim().is_empty()
        {
            return Err(ProviderError::InvalidRequest);
        }
        // Profile mediation is required: a named profile without its pinned
        // patch must refuse activation. Stock `sdk-minimal` advertises
        // `bash|pwsh` + `read_image` (feasibility R1); launching it bare
        // would silently enable native tools. Callers that already embed
        // the profile/patch in `args` (test fakes, pinned probes) pass an
        // empty `profile` — handled above as InvalidRequest only when the
        // field is blank *and* args carry no `--profile`; see below.
        let args_carry_profile = config
            .args
            .iter()
            .any(|a| a == "--profile" || a == "--patch");
        if !args_carry_profile && config.profile_patch.is_none() {
            return Err(ProviderError::InvalidRequest);
        }
        std::fs::create_dir_all(&config.home).map_err(|_| ProviderError::Unavailable)?;
        std::fs::create_dir_all(&config.cwd).map_err(|_| ProviderError::Unavailable)?;
        // Profile flags come AFTER caller args: the real `dsh` binary parses
        // `--profile/--patch` at argv level, while test fakes invoke
        // `node -e <script>` where trailing `--…` flags are still parsed as
        // node options (bad option) — hence the `--` separator before them,
        // which node treats as end-of-options (script argv) and a dsh-style
        // CLI tolerates by ignoring a bare `--` ahead of its own flags.
        let mut argv: Vec<String> = config.args.clone();
        if !args_carry_profile {
            argv.push("--".to_owned());
            argv.push("--profile".to_owned());
            argv.push(config.profile.clone());
            if let Some(patch) = &config.profile_patch {
                argv.push("--patch".to_owned());
                argv.push(patch.to_string_lossy().into_owned());
            }
        }
        let mut child = Command::new(&config.command)
            .args(&argv)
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
            sink: None,
        };
        client.initialize()?;
        client.healthy = true;
        Ok(client)
    }

    /// Install an observation sink for server→client mediation requests.
    /// The sink only observes: the turn still fails closed with
    /// `ProviderError::UnmediatedRequest` (transport code never answers
    /// `allowed-once`).
    pub fn set_mediation_sink(&mut self, sink: Box<dyn MediationSink>) {
        self.sink = Some(sink);
    }

    /// Whether native tools are provably disabled for the active profile.
    /// The pinned `deploy/dsh/profile.patch.yml` is a no-op record that
    /// does NOT disable the advertised shell tools (feasibility R1), so
    /// this stays `false` until a boot-verified overlay empties the list.
    pub fn native_tools_mediated(&self) -> bool {
        false
    }

    fn initialize(&mut self) -> Result<(), ProviderError> {
        let id = self.next_id();
        let cwd = self.config.cwd.to_string_lossy().into_owned();
        // Deliberately omit `approvalRequests` / `capabilities.userQuestions`:
        // this client has no mediation sink wired to a gateway, so the
        // runtime keeps its native answerers and any server→client request
        // that still arrives fails closed (see `request_with_events`).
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
            if is_server_request(&value) {
                if let Some(req) = mediation_request(&value)
                    && let Some(sink) = self.sink.as_mut()
                {
                    sink.on_mediation_request(&req);
                }
                return Err(ProviderError::UnmediatedRequest);
            }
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
        message_id: &str,
    ) -> Result<(Value, Vec<Value>), ProviderError> {
        let id = self.next_id();
        self.send(&json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))?;
        let deadline =
            Instant::now() + Duration::from_millis(self.config.request_timeout_ms.max(1));
        let mut response = None;
        let mut events = Vec::new();
        let mut received_receipt = false;
        let mut idle_barrier = false;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                // The prompt was already sent (session/query issued): the
                // outcome is unknown, never "unavailable".
                return Err(ProviderError::Ambiguous);
            }
            let line = match self.lines.recv_timeout(remaining) {
                Ok(line) => line,
                Err(RecvTimeoutError::Timeout) => {
                    // Sent but unacknowledged/undrained: uncertain outcome.
                    return Err(ProviderError::Ambiguous);
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(ProviderError::Ambiguous);
                }
            };
            let Ok(value) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if std::env::var("AELIA_DSH_DEBUG").is_ok() {
                eprintln!("DSH-WIRE {line}");
            }
            if is_server_request(&value) {
                if let Some(req) = mediation_request(&value)
                    && let Some(sink) = self.sink.as_mut()
                {
                    sink.on_mediation_request(&req);
                }
                return Err(ProviderError::UnmediatedRequest);
            }
            if value.get("method").and_then(Value::as_str) == Some("session.event") {
                if let Some(event) = value.pointer("/params/event") {
                    let sid = value.pointer("/params/sessionId").and_then(Value::as_str);
                    if sid == Some(request.session_id.as_str()) {
                        if !received_receipt {
                            if is_inbox_receipt(event, message_id) {
                                received_receipt = true;
                                events.push(event.clone());
                            }
                            // Pre-receipt traffic belongs to earlier/other
                            // work on this session: never collect it.
                            continue;
                        }
                        events.push(event.clone());
                    }
                }
                continue;
            }
            if value.get("method").and_then(Value::as_str) == Some("session.status")
                && received_receipt
                && value.pointer("/params/sessionId").and_then(Value::as_str)
                    == Some(request.session_id.as_str())
                && value.pointer("/params/status").and_then(Value::as_str) == Some("idle")
                && events
                    .iter()
                    .any(|e| e.get("type").and_then(Value::as_str) == Some("turn/end"))
            {
                // The correlated turn has ended and the session is idle:
                // remember the barrier. Settlement completes when the
                // `session/wait` RPC *also* resolves (below) — requiring
                // the idle frame to arrive after the wait response would
                // deadlock against a server that resolves wait promptly.
                idle_barrier = true;
                if let Some(result) = response.take() {
                    // Settlement barrier (documented equivalent of the
                    // upstream `session/wait` + RunActivity pair): all
                    // three must hold — (a) this prompt's inbox receipt
                    // observed, (b) a correlated `turn/end` collected,
                    // (c) the `session/wait` RPC resolved. An idle seen
                    // before the receipt can only be a prior turn's tail
                    // and never settles this attempt.
                    return Ok((result, events));
                }
                continue;
            }
            if value.get("id").and_then(Value::as_u64) != Some(id) {
                continue;
            }
            if value.get("error").is_some() {
                return Err(ProviderError::Unavailable);
            }
            response = Some(value.get("result").cloned().unwrap_or(Value::Null));
            if idle_barrier {
                // Turn/end + idle already observed; the wait resolution
                // (whenever it lands) completes settlement.
                return Ok((response.take().unwrap_or(Value::Null), events));
            }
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
        // Phase 1: enqueue and learn the durable messageId. The prompt is
        // sent here; a timeout/disconnect *after the send* is Uncertain
        // (Ambiguous), never Unavailable. A send failure itself (broken
        // pipe before bytes left) stays Unavailable via `request`.
        let query_id = self.next_id();
        let receipt = match self.request(
            "session/query",
            json!({
                "sessionId": request.session_id,
                "contentBlocks": [{"type":"text","text":request.prompt}],
            }),
            query_id,
        ) {
            Ok(r) => r,
            // `request` cannot tell pre-send from post-send failure; the
            // prompt bytes may already be queued server-side, so timeout
            // here is Ambiguous (mapped to Uncertain below by type).
            Err(ProviderError::Unavailable) => {
                return Ok(EngineResult::Uncertain {
                    attempt: request.attempt,
                    reason: "DSH session/query outcome is uncertain after send".into(),
                });
            }
            Err(e) => return Err(e),
        };
        let message_id = match (
            receipt.pointer("/kind").and_then(Value::as_str),
            receipt.pointer("/messageId").and_then(Value::as_str),
        ) {
            (Some("prompt"), Some(id)) if !id.is_empty() => id.to_owned(),
            _ => {
                return Ok(EngineResult::Uncertain {
                    attempt: request.attempt,
                    reason: "DSH session/query did not return a prompt receipt".into(),
                });
            }
        };
        // Phase 2: drain this prompt's own activity. `request_with_events`
        // correlates by the inbox receipt (`agent/inbox/spliced` carrying
        // `messageId`) and settles on the correlated `turn/end` itself —
        // never a bare next-idle. The `session/wait` request is issued as
        // the wire barrier (upstream: resolves only when the agent and its
        // tree are idle); its response arriving *after* the correlated
        // `turn/end` is accepted as settlement confirmation, and its
        // absence at the deadline is Uncertain.
        let (result, events) = match self.request_with_events(
            "session/wait",
            json!({"sessionId": request.session_id}),
            request,
            &message_id,
        ) {
            Ok(pair) => pair,
            Err(ProviderError::Ambiguous) => {
                return Ok(EngineResult::Uncertain {
                    attempt: request.attempt,
                    reason: "DSH prompt outcome is uncertain after send".into(),
                });
            }
            Err(e) => return Err(e),
        };
        let _ = result;
        // Usage rides `assistant/message.data.usage` (Q7); `turn/end` data
        // is `{turn, reason}` only upstream. Sum per-step totals across
        // the correlated turn; absent on every step -> None, never 0.
        let mut usage_tokens: Option<u64> = None;
        let mut finish_reason: Option<String> = None;
        for event in &events {
            match event.get("type").and_then(Value::as_str) {
                Some("assistant/message") => {
                    if let Some(total) = event
                        .pointer("/data/usage/totalTokens")
                        .and_then(Value::as_u64)
                    {
                        usage_tokens = Some(usage_tokens.unwrap_or(0) + total);
                    }
                }
                Some("turn/end") => {
                    finish_reason = event
                        .pointer("/data/reason/kind")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                }
                _ => {}
            }
        }
        let Some(kind) = finish_reason.clone() else {
            return Ok(EngineResult::Uncertain {
                attempt: request.attempt,
                reason: "DSH settled without a turn/end reason".into(),
            });
        };
        let outcome = match turn_outcome(&kind) {
            Some(o) => o,
            None => {
                return Ok(EngineResult::Uncertain {
                    attempt: request.attempt,
                    reason: format!("DSH turn/end carried unknown reason kind {kind:?}"),
                });
            }
        };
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
        match outcome {
            TurnOutcome::Completed => {
                if text.trim().is_empty() {
                    // Upstream: a completed turn with no visible assistant
                    // text (e.g. empty reply) is a legitimate empty
                    // completion only when it carried usage accounting;
                    // without either signal it is indistinguishable from a
                    // dropped stream — stay Uncertain.
                    if usage_tokens.is_none() {
                        return Ok(EngineResult::Uncertain {
                            attempt: request.attempt,
                            reason: "DSH settled without assistant text".into(),
                        });
                    }
                }
                Ok(EngineResult::Completed {
                    attempt: request.attempt,
                    text,
                    finish_reason: Some(finish_reason_text(&kind)),
                    usage_tokens,
                })
            }
            TurnOutcome::MaxTokens => Ok(EngineResult::Uncertain {
                attempt: request.attempt,
                reason: "DSH turn ended at max-tokens".into(),
            }),
            TurnOutcome::Error => Ok(EngineResult::Uncertain {
                attempt: request.attempt,
                reason: "DSH turn ended in error".into(),
            }),
            TurnOutcome::Aborted => Ok(EngineResult::Uncertain {
                attempt: request.attempt,
                reason: "DSH turn was aborted".into(),
            }),
            TurnOutcome::Blocked => Ok(EngineResult::Uncertain {
                attempt: request.attempt,
                reason: "DSH turn was blocked".into(),
            }),
            TurnOutcome::Interrupted | TurnOutcome::Forked => Ok(EngineResult::Uncertain {
                attempt: request.attempt,
                reason: format!("DSH turn ended as {kind}"),
            }),
        }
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
