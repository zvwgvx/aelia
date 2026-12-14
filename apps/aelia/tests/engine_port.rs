use aelia_domain::{
    AttemptRef, EngineCancelStatus, EngineHealth, EnginePort, EngineRequest, EngineResult, TaskId,
};
use aelia_infra::provider::{DshSessionClient, DshSessionConfig};

#[test]
fn engine_port_maps_prompt_query_and_events_to_fenced_result() {
    let script = r#"
let buffer = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', (chunk) => {
  buffer += chunk;
  let lines = buffer.split('\n');
  buffer = lines.pop() || '';
  for (const line of lines) {
    if (!line.trim()) continue;
    const req = JSON.parse(line);
    if (req.method === 'initialize') {
      process.stdout.write(JSON.stringify({jsonrpc:'2.0', id:req.id, result:{serverInfo:{name:'deepseek-harness-sdk-runtime', version:'0.3.0-rc.1'}}}) + '\n');
    } else if (req.method === 'session/query') {
      process.stdout.write(JSON.stringify({jsonrpc:'2.0', id:req.id, result:{kind:'prompt', messageId:'msg-1'}}) + '\n');
      process.stdout.write(JSON.stringify({jsonrpc:'2.0', method:'session.event', params:{sessionId:req.params.sessionId, event:{type:'assistant/message', data:{message:{content:[{type:'text', text:'fixture reply'}]}}}}}) + '\n');
      process.stdout.write(JSON.stringify({jsonrpc:'2.0', method:'session.event', params:{sessionId:req.params.sessionId, event:{type:'turn/end', data:{reason:{kind:'stop'}, usage:{totalTokens:9}}}}}) + '\n');
      process.stdout.write(JSON.stringify({jsonrpc:'2.0', method:'session.status', params:{sessionId:req.params.sessionId, status:'idle'}}) + '\n');
    } else if (req.method === 'shutdown') {
      process.stdout.write(JSON.stringify({jsonrpc:'2.0', id:req.id, result:{}}) + '\n');
      process.exit(0);
    }
  }
});
"#;
    let config = DshSessionConfig {
        command: "node".into(),
        args: vec!["-e".into(), script.into()],
        profile: "sdk-minimal".into(),
        home: std::env::temp_dir().join("aelia-dsh-fixture-home"),
        cwd: std::env::temp_dir(),
        provider: "fixture".into(),
        model: "fixture-model".into(),
        max_tokens: 256,
        request_timeout_ms: 5_000,
    };
    let mut client = DshSessionClient::start(config).unwrap();
    let request = EngineRequest {
        attempt: AttemptRef {
            task_id: TaskId(7),
            attempt_id: 3,
            fence: 2,
        },
        entity: aelia_domain::EntityId::new("aelia"),
        session_id: "fixture-session".into(),
        prompt: "Reply OK".into(),
        context_ref: "ctx-1".into(),
        identity_revision: 1,
        state_revision: 1,
        deadline_unix_ms: 9_999_999_999,
        max_output_tokens: 256,
    };
    assert_eq!(client.health().unwrap(), EngineHealth::Ready);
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
            assert_eq!(finish_reason.as_deref(), Some("stop"));
        }
        other => panic!("unexpected {other:?}"),
    }
    assert_eq!(
        client.cancel(request.attempt).unwrap(),
        EngineCancelStatus::NoPerTurnCancel
    );
}
