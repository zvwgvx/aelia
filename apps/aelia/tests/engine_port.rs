use aelia_domain::{
    AttemptRef, EngineCancelStatus, EngineFailure, EngineHealth, EnginePort, EngineRequest,
    EngineResult, ProviderError, TaskId,
};
use aelia_infra::engine::dsharness::session::{DshSessionClient, DshSessionConfig};
use std::path::PathBuf;

/// Real pinned wire shape (deepseek-harness v0.3.0-rc.1):
/// - `session/query` -> `{kind:'prompt', messageId}` (durable receipt)
/// - `agent/inbox/spliced` with `data.inserted[].id == messageId`
/// - usage on `assistant/message.data.usage.totalTokens` (NOT turn/end)
/// - `turn/end.data.reason.kind` in {completed, aborted, blocked, error,
///   max-tokens, interrupted, forked} (NOT the fixture's old `stop`)
/// - `session/wait` resolves only after idle; no bare-idle settlement.
fn fake_script(opts: FakeOpts) -> String {
    let stale_pre_receipt = if opts.stale_pre_receipt {
        // A prior turn's tail on the same session, emitted BEFORE this
        // prompt's receipt: old client settled on it (wrong attempt).
        r#"process.stdout.write(JSON.stringify({jsonrpc:'2.0', method:'session.event', params:{sessionId:req.params.sessionId, event:{type:'assistant/message', seq:1, time:1, data:{turn:0, step:0, stream:[], message:{content:[{type:'text', text:'STALE PRIOR TURN'}]}, usage:{inputTokens:1, outputTokens:1, totalTokens:2}}}}}) + '\n');
      process.stdout.write(JSON.stringify({jsonrpc:'2.0', method:'session.event', params:{sessionId:req.params.sessionId, event:{type:'turn/end', seq:2, time:2, data:{turn:0, reason:{kind:'completed'}}}}}) + '\n');
      process.stdout.write(JSON.stringify({jsonrpc:'2.0', method:'session.status', params:{sessionId:req.params.sessionId, status:'idle'}}) + '\n');"#
    } else {
        ""
    };
    let usage = if opts.usage_on_turn_end {
        // Legacy WRONG shape: the reply still arrives as an
        // assistant/message (without usage); usage is (wrongly) placed
        // on turn/end only. The client must take the text from the
        // assistant/message and ignore turn/end usage -> usage None.
        r#"process.stdout.write(JSON.stringify({jsonrpc:'2.0', method:'session.event', params:{sessionId:req.params.sessionId, event:{type:'assistant/message', seq:5, time:5, data:{turn:1, step:0, stream:[], message:{content:[{type:'text', text:'fixture reply'}]}}}}}) + '\n');
      process.stdout.write(JSON.stringify({jsonrpc:'2.0', method:'session.event', params:{sessionId:req.params.sessionId, event:{type:'turn/end', seq:9, time:9, data:{turn:1, reason:{kind:'completed'}, usage:{totalTokens:99}}}}}) + '\n');"#.to_owned()
    } else {
        let usage_field = if opts.usage_absent {
            ""
        } else {
            ", usage:{inputTokens:4, outputTokens:5, totalTokens:9}"
        };
        let text = if opts.missing_text {
            ""
        } else {
            "fixture reply"
        };
        let assistant = format!(
            r#"process.stdout.write(JSON.stringify({{jsonrpc:'2.0', method:'session.event', params:{{sessionId:req.params.sessionId, event:{{type:'assistant/message', seq:5, time:5, data:{{turn:1, step:0, stream:[], message:{{content:[{{type:'text', text:'{text}'}}]}}{usage_field}}}}}}}}}) + '\n');"#,
        );
        let mut reason = serde_json::json!({"kind": opts.reason});
        if let Some(code) = opts.error_code {
            reason["error"] =
                serde_json::json!({"code": code, "message": "sensitive upstream detail"});
        }
        let turn_end = format!(
            r#"process.stdout.write(JSON.stringify({{jsonrpc:'2.0', method:'session.event', params:{{sessionId:req.params.sessionId, event:{{type:'turn/end', seq:6, time:6, data:{{turn:1, reason:{reason}}}}}}}}}) + '\n');"#,
        );
        format!("{assistant}\n      {turn_end}")
    };
    let usage_line = usage;
    let approval = if opts.approval_mid_turn {
        r#"process.stdout.write(JSON.stringify({jsonrpc:'2.0', id:77, method:'approval/request', params:{sessionId:req.params.sessionId, toolName:'bash', callId:'call-1', reason:'needs shell'}}) + '\n');"#
    } else {
        ""
    };
    let hang = if opts.hang_after_receipt {
        // After the receipt, emit nothing more (no turn/end, no idle):
        // client must time out into Uncertain, never Completed/Unavailable.
        ""
    } else {
        ""
    };
    format!(
        r#"
let buffer = '';
process.stdin.setEncoding('utf8');
let waiters = [];
let turnDone = false;
function emitTurn(req) {{
  process.stdout.write(JSON.stringify({{jsonrpc:'2.0', method:'session.event', params:{{sessionId:req.params.sessionId, event:{{type:'agent/inbox/spliced', seq:3, time:3, data:{{target:'pending', start:0, inserted:[{{id:'msg-1'}}]}}}}}}}}) + '\n');
  {approval}
  {usage_line}
  {hang}
  if (!{hang_flag}) {{
    process.stdout.write(JSON.stringify({{jsonrpc:'2.0', method:'session.status', params:{{sessionId:req.params.sessionId, status:'idle'}}}}) + '\n');
    turnDone = true;
    for (const w of waiters.splice(0)) {{
      process.stdout.write(JSON.stringify({{jsonrpc:'2.0', id:w, result:{{}}}}) + '\n');
    }}
  }}
}}
process.stdin.on('data', (chunk) => {{
  buffer += chunk;
  let lines = buffer.split('\n');
  buffer = lines.pop() || '';
  for (const line of lines) {{
    if (!line.trim()) continue;
    const req = JSON.parse(line);
    if (req.method === 'initialize') {{
      process.stdout.write(JSON.stringify({{jsonrpc:'2.0', id:req.id, result:{{serverInfo:{{name:'deepseek-harness-sdk-runtime', version:'0.0.1'}}}}}}) + '\n');
    }} else if (req.method === 'session/query') {{
      process.stdout.write(JSON.stringify({{jsonrpc:'2.0', id:req.id, result:{{kind:'prompt', messageId:'msg-1'}}}}) + '\n');
      {stale_pre_receipt}
      emitTurn(req);
    }} else if (req.method === 'session/wait') {{
      if ({hang_flag}) {{ /* never resolve: exercises deadline -> Uncertain */ }}
      else if (turnDone) process.stdout.write(JSON.stringify({{jsonrpc:'2.0', id:req.id, result:{{}}}}) + '\n');
      else waiters.push(req.id);
    }} else if (req.method === 'shutdown') {{
      process.stdout.write(JSON.stringify({{jsonrpc:'2.0', id:req.id, result:{{}}}}) + '\n');
      process.exit(0);
    }}
  }}
}});
"#,
        hang_flag = opts.hang_after_receipt
    )
}

#[derive(Clone, Copy)]
struct FakeOpts {
    reason: &'static str,
    error_code: Option<&'static str>,
    missing_text: bool,
    usage_on_turn_end: bool,
    usage_absent: bool,
    stale_pre_receipt: bool,
    approval_mid_turn: bool,
    hang_after_receipt: bool,
}

impl Default for FakeOpts {
    fn default() -> Self {
        Self {
            reason: "completed",
            error_code: None,
            missing_text: false,
            usage_on_turn_end: false,
            usage_absent: false,
            stale_pre_receipt: false,
            approval_mid_turn: false,
            hang_after_receipt: false,
        }
    }
}

fn fake_client(opts: FakeOpts, tag: &str) -> DshSessionClient {
    let script = fake_script(opts);
    let patch: PathBuf = [
        env!("CARGO_MANIFEST_DIR"),
        "tests",
        "support",
        "fake.patch.yml",
    ]
    .iter()
    .collect();
    let config = DshSessionConfig {
        command: "node".into(),
        // No --profile/--patch in args: start() must add them from the
        // config fields (see profile_application test below).
        args: vec!["-e".into(), script],
        profile: "sdk-minimal".into(),
        profile_patch: Some(patch),
        home: std::env::temp_dir().join(format!("aelia-dsh-fixture-{tag}")),
        cwd: std::env::temp_dir(),
        provider: "fixture".into(),
        model: "fixture-model".into(),
        max_tokens: 256,
        request_timeout_ms: if opts.hang_after_receipt { 600 } else { 5_000 },
    };
    DshSessionClient::start(config).expect("fake DSH runtime must initialize")
}

fn request(session: &str) -> EngineRequest {
    EngineRequest {
        attempt: AttemptRef {
            task_id: TaskId(7),
            attempt_id: 3,
            fence: 2,
        },
        entity: aelia_domain::EntityId::new("aelia"),
        session_id: session.into(),
        system_prompt: None,
        prompt: "Reply OK".into(),
        context_ref: "ctx-1".into(),
        identity_revision: 1,
        state_revision: 1,
        deadline_unix_ms: u64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis(),
        )
        .unwrap()
            + 5_000,
        max_output_tokens: 256,
    }
}

#[test]
fn engine_port_maps_prompt_query_and_events_to_fenced_result() {
    let mut client = fake_client(FakeOpts::default(), "basic");
    let request = request("fixture-session");
    assert_eq!(client.health().unwrap(), EngineHealth::Ready);
    // Native tools are NOT disabled by the pinned no-op patch (R1):
    // the client must not claim otherwise.
    assert!(!client.native_tools_mediated());
    match client.execute(&request).unwrap() {
        EngineResult::Completed {
            attempt,
            text,
            usage_tokens,
            finish_reason,
        } => {
            assert_eq!(attempt, request.attempt);
            assert_eq!(text, "fixture reply");
            assert_eq!(usage_tokens, Some(9));
            // Upstream `completed` collapses to `stop`-equivalent.
            assert_eq!(finish_reason.as_deref(), Some("stop"));
        }
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(
        client.cancel(request.attempt).unwrap(),
        EngineCancelStatus::NoPerTurnCancel
    );
}

#[test]
fn prepared_dsh_sessions_are_opaque_and_not_reused() {
    let mut client = fake_client(FakeOpts::default(), "opaque-session");
    let mut request = request("");
    request.entity = aelia_domain::EntityId::new("entity-private-sentinel");
    let session = client.prepare_session(&request).unwrap().unwrap();
    let next = client.prepare_session(&request).unwrap().unwrap();
    for id in [&session, &next] {
        assert_eq!(id.len(), 32);
        assert!(id.bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert!(!id.contains("entity-private-sentinel"));
    }
    assert_ne!(session, next);
    request.session_id = session;
    assert!(
        matches!(client.execute(&request), Ok(EngineResult::Completed { attempt, .. }) if attempt == request.attempt)
    );
}

#[test]
fn usage_is_read_from_assistant_message_not_turn_end() {
    let mut client = fake_client(
        FakeOpts {
            usage_on_turn_end: true,
            ..FakeOpts::default()
        },
        "turnend-usage",
    );
    let req = request("fixture-turnend-usage");
    match client.execute(&req).unwrap() {
        EngineResult::Completed {
            text, usage_tokens, ..
        } => {
            assert_eq!(text, "fixture reply");
            // turn/end usage is ignored upstream-of-Q7: proves the reader
            // moved to assistant/message (here absent on that event).
            assert_eq!(usage_tokens, None);
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn absent_usage_stays_none_never_zero() {
    let mut client = fake_client(
        FakeOpts {
            usage_absent: true,
            ..FakeOpts::default()
        },
        "no-usage",
    );
    let req = request("fixture-no-usage");
    match client.execute(&req).unwrap() {
        EngineResult::Completed { usage_tokens, .. } => assert_eq!(usage_tokens, None),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn stale_pre_receipt_turn_cannot_settle_this_attempt() {
    let mut client = fake_client(
        FakeOpts {
            stale_pre_receipt: true,
            ..FakeOpts::default()
        },
        "stale",
    );
    let req = request("fixture-stale");
    match client.execute(&req).unwrap() {
        EngineResult::Completed {
            text, usage_tokens, ..
        } => {
            // The stale prior-turn event (pre-receipt) must be ignored:
            // reply and usage come from THIS prompt's correlated turn.
            assert_eq!(text, "fixture reply");
            assert_eq!(usage_tokens, Some(9));
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn known_terminal_failure_does_not_expose_text_or_claim_success() {
    use EngineFailure::*;
    for (reason, error_code, failure) in [
        ("max-tokens", None, Exhausted),
        ("error", None, Failed),
        ("aborted", None, Cancelled),
        ("blocked", None, Failed),
        ("interrupted", None, Cancelled),
        ("forked", None, Failed),
        ("error", Some("TIMEOUT"), TimedOut),
        ("error", Some("INVALID_TOOL_ARGUMENTS"), InvalidOutput),
        ("error", Some("AELIA_GENERATION_BUDGET"), Exhausted),
        ("error", Some("EMPTY_RESPONSE"), MissingFinalResponse),
        ("completed", None, MissingFinalResponse),
    ] {
        let tag = error_code.unwrap_or(reason);
        let mut client = fake_client(
            FakeOpts {
                reason,
                error_code,
                missing_text: reason == "completed",
                ..FakeOpts::default()
            },
            tag,
        );
        let req = request(&format!("fixture-{tag}"));
        assert_eq!(
            client.execute(&req).unwrap(),
            EngineResult::TerminalFailure {
                attempt: req.attempt,
                failure,
                usage_tokens: Some(9),
            },
            "{tag}"
        );
    }
    let mut client = fake_client(
        FakeOpts {
            reason: "unrecognized",
            ..FakeOpts::default()
        },
        "unrecognized",
    );
    assert!(matches!(
        client.execute(&request("fixture-unrecognized")).unwrap(),
        EngineResult::Uncertain { .. }
    ));
}

#[test]
fn timeout_after_send_is_uncertain_not_unavailable() {
    let mut client = fake_client(
        FakeOpts {
            hang_after_receipt: true,
            ..FakeOpts::default()
        },
        "hang",
    );
    let req = request("fixture-hang");
    match client.execute(&req) {
        Ok(EngineResult::Uncertain { attempt, .. }) => {
            assert_eq!(attempt, req.attempt);
        }
        other => panic!("expected Ok(Uncertain) after send timeout, got {other:?}"),
    }
}

#[test]
fn server_approval_request_fails_closed_and_is_never_answered() {
    let mut client = fake_client(
        FakeOpts {
            approval_mid_turn: true,
            ..FakeOpts::default()
        },
        "approval",
    );
    let sink = RecordingSink::default();
    let shared = sink.shared();
    client.set_mediation_sink(Box::new(sink));
    let req = request("fixture-approval");
    let err = client.execute(&req).expect_err("approval must fail closed");
    assert_eq!(err, ProviderError::UnmediatedRequest);
    // The sink observed the request (audit), but nothing granted it:
    // transport code must never reply `allowed-once`.
    let seen = shared.lock().unwrap().clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].kind, "approval/request");
    assert_eq!(seen[0].tool_name.as_deref(), Some("bash"));
}

#[derive(Default)]
struct RecordingSink {
    seen: std::sync::Arc<std::sync::Mutex<Vec<aelia_domain::MediationRequest>>>,
}
impl RecordingSink {
    fn shared(&self) -> std::sync::Arc<std::sync::Mutex<Vec<aelia_domain::MediationRequest>>> {
        self.seen.clone()
    }
}
impl aelia_domain::MediationSink for RecordingSink {
    fn on_mediation_request(&mut self, request: &aelia_domain::MediationRequest) {
        self.seen.lock().unwrap().push(request.clone());
    }
}

#[test]
fn profile_without_pinned_patch_refuses_activation() {
    // Stock sdk-minimal advertises native shell tools; naming a profile
    // without its pinned patch must refuse to start (never launch stock).
    let config = DshSessionConfig {
        command: "node".into(),
        args: vec!["-e".into(), "process.exit(0)".into()],
        profile: "sdk-minimal".into(),
        profile_patch: None,
        home: std::env::temp_dir().join("aelia-dsh-nopatch-home"),
        cwd: std::env::temp_dir(),
        provider: "fixture".into(),
        model: "fixture-model".into(),
        max_tokens: 256,
        request_timeout_ms: 1_000,
    };
    assert_eq!(
        DshSessionClient::start(config).map(|_| ()),
        Err(ProviderError::InvalidRequest)
    );
}

#[test]
fn start_applies_profile_and_patch_args_when_configured() {
    // The fake records argv; start() must inject --profile/--patch from
    // config (args carry neither). Proves `profile` is actually applied.
    let patch: PathBuf = [
        env!("CARGO_MANIFEST_DIR"),
        "tests",
        "support",
        "fake.patch.yml",
    ]
    .iter()
    .collect();
    let argv_file = std::env::temp_dir().join(format!("aelia-dsh-argv-{}.txt", std::process::id()));
    let script = format!(
        r#"
require('fs').writeFileSync({argv:?}, JSON.stringify(process.argv));
let buffer='';
process.stdin.setEncoding('utf8');
process.stdin.on('data',(chunk)=>{{
  buffer+=chunk; let lines=buffer.split('\n'); buffer=lines.pop()||'';
  for (const line of lines) {{
    if(!line.trim()) continue;
    const req=JSON.parse(line);
    if(req.method==='initialize') process.stdout.write(JSON.stringify({{jsonrpc:'2.0', id:req.id, result:{{serverInfo:{{name:'deepseek-harness-sdk-runtime', version:'0.0.1'}}}}}})+'\n');
    else if(req.method==='shutdown') {{ process.stdout.write(JSON.stringify({{jsonrpc:'2.0', id:req.id, result:{{}}}})+'\n'); process.exit(0); }}
  }}
}});
"#,
        argv = argv_file.to_string_lossy()
    );
    let config = DshSessionConfig {
        command: "node".into(),
        args: vec!["-e".into(), script],
        profile: "sdk-minimal".into(),
        profile_patch: Some(patch.clone()),
        home: std::env::temp_dir().join("aelia-dsh-argv-home"),
        cwd: std::env::temp_dir(),
        provider: "fixture".into(),
        model: "fixture-model".into(),
        max_tokens: 256,
        request_timeout_ms: 5_000,
    };
    let _client = DshSessionClient::start(config).expect("fake must initialize");
    let argv: Vec<String> =
        serde_json::from_str(&std::fs::read_to_string(&argv_file).unwrap()).unwrap();
    assert!(argv.iter().any(|a| a == "--profile"), "argv={argv:?}");
    let pi = argv.iter().position(|a| a == "--profile").unwrap();
    assert_eq!(argv[pi + 1], "sdk-minimal");
    assert!(argv.iter().any(|a| a == "--patch"), "argv={argv:?}");
    let pa = argv.iter().position(|a| a == "--patch").unwrap();
    assert_eq!(argv[pa + 1], patch.to_string_lossy());
}
