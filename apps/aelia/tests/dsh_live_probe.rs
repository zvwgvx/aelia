//! Task 4 (G-D0) ignored live/wire probe for DSHarness feasibility,
//! updated for the Task 12 contract fixes (B1–B4).
//!
//! Default (ignored) run: hermetic fake-runtime checks of the current
//! `DshSessionClient` NDJSON mapping against the REAL pinned wire shapes
//! (deepseek-harness v0.3.0-rc.1):
//!   cargo test --offline --locked -p aelia --test dsh_live_probe
//!
//! Opt-in live mode (requires env, never runs by default):
//!   AELIA_DSH_LIVE=1 AELIA_DSH_BIN=<built dsh bin> \
//!   AELIA_DSH_HOME=<fresh temp dir> cargo test --offline --locked -p aelia \
//!     --test dsh_live_probe -- --ignored --nocapture
//! The live test launches ONLY the sdk-minimal profile with the
//! `deploy/dsh/profile.patch.yml` overlay passed via
//! `DshSessionConfig.profile_patch` (start() injects `--profile/--patch`),
//! synthetic prompts only. It still refuses a bare profile (no patch) and
//! never claims native tools are disabled: the pinned overlay is a no-op
//! record (feasibility R1), so `native_tools_mediated()` stays false.

use aelia_domain::{
    AttemptRef, EngineCancelStatus, EngineHealth, EnginePort, EngineRequest, EngineResult,
    EntityId, TaskId,
};
use aelia_infra::provider::{DshSessionClient, DshSessionConfig};
use std::path::PathBuf;

/// Fake NDJSON runtime speaking the documented SDK wire (see feasibility
/// §2). Emits `agent/inbox/spliced` receipt, usage on
/// `assistant/message`, `turn/end` reason `completed`, then
/// `session/wait` resolution + idle — the real shapes. (`usage_on_turn_end`
/// keeps the legacy WRONG shape available to prove it is ignored.)
fn fake_script(usage_on_turn_end: bool) -> String {
    let (assistant_line, end_line) = if usage_on_turn_end {
        (
            r#"process.stdout.write(JSON.stringify({jsonrpc:'2.0', method:'session.event', params:{sessionId:req.params.sessionId, event:{type:'assistant/message', seq:5, time:5, data:{turn:1, step:0, stream:[], message:{content:[{type:'text', text:'fixture reply'}]}}}}}) + '\n');"#.to_owned(),
            // Wrong on purpose: upstream turn/end data is {turn, reason} only.
            r#"process.stdout.write(JSON.stringify({jsonrpc:'2.0', method:'session.event', params:{sessionId:req.params.sessionId, event:{type:'turn/end', seq:6, time:6, data:{turn:1, reason:{kind:'completed'}, usage:{totalTokens:99}}}}}) + '\n');"#.to_owned(),
        )
    } else {
        (
            r#"process.stdout.write(JSON.stringify({jsonrpc:'2.0', method:'session.event', params:{sessionId:req.params.sessionId, event:{type:'assistant/message', seq:5, time:5, data:{turn:1, step:0, stream:[], message:{content:[{type:'text', text:'fixture reply'}]}, usage:{inputTokens:4, outputTokens:5, totalTokens:9}}}}}) + '\n');"#.to_owned(),
            r#"process.stdout.write(JSON.stringify({jsonrpc:'2.0', method:'session.event', params:{sessionId:req.params.sessionId, event:{type:'turn/end', seq:6, time:6, data:{turn:1, reason:{kind:'completed'}}}}}) + '\n');"#.to_owned(),
        )
    };
    format!(
        r#"
let buffer = '';
process.stdin.setEncoding('utf8');
let waiters = [];
let turnDone = false;
function emitTurn(req) {{
  process.stdout.write(JSON.stringify({{jsonrpc:'2.0', method:'session.event', params:{{sessionId:req.params.sessionId, event:{{type:'agent/inbox/spliced', seq:3, time:3, data:{{target:'pending', start:0, inserted:[{{id:'msg-1'}}]}}}}}}}}) + '\n');
  {assistant_line}
  {end_line}
  process.stdout.write(JSON.stringify({{jsonrpc:'2.0', method:'session.status', params:{{sessionId:req.params.sessionId, status:'idle'}}}}) + '\n');
  turnDone = true;
  for (const w of waiters.splice(0)) {{
    process.stdout.write(JSON.stringify({{jsonrpc:'2.0', id:w, result:{{}}}}) + '\n');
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
      process.stdout.write(JSON.stringify({{jsonrpc:'2.0', id:req.id, result:{{serverInfo:{{name:'deepseek-harness-sdk-runtime', version:'0.3.0-rc.1'}}}}}}) + '\n');
    }} else if (req.method === 'session/query') {{
      process.stdout.write(JSON.stringify({{jsonrpc:'2.0', id:req.id, result:{{kind:'prompt', messageId:'msg-1'}}}}) + '\n');
      emitTurn(req);
    }} else if (req.method === 'session/wait') {{
      if (turnDone) process.stdout.write(JSON.stringify({{jsonrpc:'2.0', id:req.id, result:{{}}}}) + '\n');
      else waiters.push(req.id);
    }} else if (req.method === 'shutdown') {{
      process.stdout.write(JSON.stringify({{jsonrpc:'2.0', id:req.id, result:{{}}}}) + '\n');
      process.exit(0);
    }}
  }}
}});
"#
    )
}

fn fake_client(script: String, home: PathBuf) -> DshSessionClient {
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
        args: vec!["-e".into(), script],
        profile: "sdk-minimal".into(),
        profile_patch: Some(patch),
        home,
        cwd: std::env::temp_dir(),
        provider: "fixture".into(),
        model: "fixture-model".into(),
        max_tokens: 256,
        request_timeout_ms: 5_000,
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
        entity: EntityId::new("aelia"),
        session_id: session.into(),
        prompt: "Reply OK".into(),
        context_ref: "ctx-1".into(),
        identity_revision: 1,
        state_revision: 1,
        deadline_unix_ms: 9_999_999_999,
        max_output_tokens: 256,
    }
}

#[test]
fn wire_usage_on_assistant_message_is_surfaced() {
    // Correct upstream shape (Q7): usage rides assistant/message.
    let home =
        std::env::temp_dir().join(format!("aelia-dsh-probe-assistant-{}", std::process::id()));
    let mut client = fake_client(fake_script(false), home);
    let req = request("probe-assistant");
    assert_eq!(client.health().unwrap(), EngineHealth::Ready);
    // The no-op pinned overlay does NOT disable native tools (R1).
    assert!(!client.native_tools_mediated());
    match client.execute(&req).unwrap() {
        EngineResult::Completed {
            attempt,
            text,
            usage_tokens,
            finish_reason,
        } => {
            assert_eq!(attempt, req.attempt);
            assert_eq!(text, "fixture reply");
            assert_eq!(usage_tokens, Some(9));
            assert_eq!(finish_reason.as_deref(), Some("stop"));
        }
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(
        client.cancel(req.attempt).unwrap(),
        EngineCancelStatus::NoPerTurnCancel
    );
}

#[test]
fn wire_legacy_usage_on_turn_end_is_ignored() {
    // Legacy WRONG shape: usage must NOT be read from turn/end anymore.
    let home = std::env::temp_dir().join(format!("aelia-dsh-probe-turnend-{}", std::process::id()));
    let mut client = fake_client(fake_script(true), home);
    let req = request("probe-turnend");
    match client.execute(&req).unwrap() {
        EngineResult::Completed {
            attempt,
            text,
            usage_tokens,
            finish_reason,
        } => {
            assert_eq!(attempt, req.attempt);
            assert_eq!(text, "fixture reply");
            assert_eq!(usage_tokens, None);
            assert_eq!(finish_reason.as_deref(), Some("stop"));
        }
        other => panic!("unexpected {other:?}"),
    }
}

/// Opt-in pinned-profile probe. Ignored by default; requires explicit env.
/// Never launches a stock profile without the pinned overlay (start()
/// refuses `profile_patch: None`), never uses a real credential from the
/// repo, and uses synthetic text only.
#[test]
#[ignore = "opt-in pinned DSH live probe; set AELIA_DSH_LIVE=1 (see file header)"]
fn dsh_live_pinned_profile_probe() {
    assert_eq!(
        std::env::var("AELIA_DSH_LIVE").ok().as_deref(),
        Some("1"),
        "set AELIA_DSH_LIVE=1 to run the pinned live probe"
    );
    let bin = std::env::var("AELIA_DSH_BIN").expect("AELIA_DSH_BIN must name the built dsh binary");
    let home = PathBuf::from(
        std::env::var("AELIA_DSH_HOME").expect("AELIA_DSH_HOME must name a fresh synthetic home"),
    );
    let patch = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../deploy/dsh/profile.patch.yml")
        .canonicalize()
        .expect("deploy/dsh/profile.patch.yml must exist (no-op record)");
    let hash = format!("{:x}", {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        std::fs::read(&patch).unwrap().hash(&mut h);
        h.finish()
    });
    // Recorded (not asserted) so Task 12/18 can pin the overlay hash:
    // sha256 8a474dddd7d4e609078cfb50ecf432c718c406df0ee44d6b622d134de80fc821
    // at G-D0; this DefaultHasher value only proves the file was read.
    let _ = hash.len();
    let config = DshSessionConfig {
        command: bin,
        // Empty args: start() injects --profile/--patch from config.
        args: vec![],
        profile: "sdk-minimal".into(),
        profile_patch: Some(patch),
        home,
        cwd: std::env::temp_dir(),
        provider: "deepseek-official".into(),
        model: std::env::var("AELIA_DSH_MODEL").unwrap_or_else(|_| "deepseek-v4-flash".into()),
        max_tokens: 256,
        request_timeout_ms: 30_000,
    };
    let mut client = DshSessionClient::start(config).expect("pinned sdk-minimal must initialize");
    assert_eq!(client.health().unwrap(), EngineHealth::Ready);
    // R1 still open: the no-op overlay does not disable native tools.
    assert!(!client.native_tools_mediated());
    let req = EngineRequest {
        attempt: AttemptRef {
            task_id: TaskId(1),
            attempt_id: 1,
            fence: 1,
        },
        entity: EntityId::new("aelia"),
        session_id: "aelia-probe-live".into(),
        prompt: "Reply with exactly: AELIA-SENTINEL-7f3c9e2a".into(),
        context_ref: "ctx-live-1".into(),
        identity_revision: 1,
        state_revision: 1,
        deadline_unix_ms: 9_999_999_999,
        max_output_tokens: 256,
    };
    let result = client.execute(&req).expect("live execute must settle");
    match &result {
        EngineResult::Completed {
            text, usage_tokens, ..
        } => {
            assert!(!text.is_empty(), "live reply must carry text: {result:?}");
            // Q7 fixed: usage now comes from assistant/message.
            eprintln!("PREFLIGHT live usage_tokens={usage_tokens:?}");
        }
        other => panic!("expected Completed, got {other:?}"),
    }
    assert_eq!(
        client.cancel(req.attempt).unwrap(),
        EngineCancelStatus::NoPerTurnCancel,
        "SDK wire has no per-turn cancel (Q5)"
    );
}
