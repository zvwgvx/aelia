use super::DshSessionClient;
use aelia_domain::{
    AttemptRef, CapabilitySink, ENGINE_MEMORY_MAX_CALLS as MAX_MEMORY_CALLS,
    ENGINE_MEMORY_MAX_QUERY_BYTES as MAX_MEMORY_QUERY_BYTES,
    ENGINE_MEMORY_MAX_RESULT_BYTES as MAX_MEMORY_RESULT_BYTES, EngineMemoryOutcome,
    EngineMemoryRequest, EngineRequest, MemoryReadBudget, ProviderError, valid_perception_id,
};
use serde_json::{Value, json};
use std::time::{Duration, Instant};

const MEMORY_TOOL: &str = "aelia_memory_investigate";
const MAX_MEMORY_WAIT: Duration = Duration::from_secs(25);

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct MemoryToolArguments {
    query: String,
}

#[derive(Default)]
pub(super) struct BridgeTurn {
    pending: Option<BridgeCall>,
    used_calls: Vec<String>,
    used_requests: Vec<String>,
}

struct BridgeCall {
    call_id: String,
    step: u64,
    query: String,
    result: Option<Value>,
}

impl BridgeTurn {
    pub(super) fn has_pending_call(&self) -> bool {
        self.pending.is_some()
    }

    pub(super) fn observe_tool(&mut self, event: &Value, kind: &str) -> Result<(), ProviderError> {
        let invalid = ProviderError::UnmediatedRequest;
        let step = event
            .pointer("/data/step")
            .and_then(Value::as_u64)
            .ok_or(invalid.clone())?;
        match kind {
            "tool/call" => {
                let id = event
                    .pointer("/data/callId")
                    .and_then(Value::as_str)
                    .filter(|id| valid_perception_id(id))
                    .ok_or(invalid.clone())?;
                if event.pointer("/data/name").and_then(Value::as_str) != Some(MEMORY_TOOL)
                    || self.pending.is_some()
                    || self.used_calls.iter().any(|used| used == id)
                    || self.used_calls.len() >= MAX_MEMORY_CALLS
                {
                    return Err(invalid);
                }
                let query = event
                    .pointer("/data/arguments")
                    .and_then(Value::as_str)
                    .filter(|args| args.len() <= MAX_MEMORY_QUERY_BYTES * 6 + 64)
                    .and_then(|args| serde_json::from_str::<MemoryToolArguments>(args).ok())
                    .map(|args| args.query)
                    .filter(|query| {
                        !query.trim().is_empty() && query.len() <= MAX_MEMORY_QUERY_BYTES
                    })
                    .ok_or(invalid)?;
                self.used_calls.push(id.into());
                self.pending = Some(BridgeCall {
                    call_id: id.into(),
                    step,
                    query,
                    result: None,
                });
                Ok(())
            }
            "tool/result" => {
                let call = self.pending.take().ok_or(invalid.clone())?;
                let message = event.pointer("/data/message").ok_or(invalid.clone())?;
                if call.step != step
                    || message.get("toolCallId").and_then(Value::as_str) != Some(&call.call_id)
                    || message
                        .get("isError")
                        .is_some_and(|error| error.as_bool() != Some(false))
                {
                    return Err(invalid);
                }
                let [content] = message
                    .get("content")
                    .and_then(Value::as_array)
                    .map(Vec::as_slice)
                    .ok_or(invalid.clone())?
                else {
                    return Err(invalid);
                };
                let result = content
                    .get("text")
                    .and_then(Value::as_str)
                    .filter(|text| text.len() <= MAX_MEMORY_RESULT_BYTES)
                    .and_then(|text| serde_json::from_str::<Value>(text).ok());
                if content.get("type").and_then(Value::as_str) != Some("text")
                    || result.is_none()
                    || result != call.result
                {
                    return Err(invalid);
                }
                Ok(())
            }
            _ => Err(invalid),
        }
    }

    fn accept_request(
        &mut self,
        frame: &Value,
        request: &EngineRequest,
        current_session: Option<&str>,
        active: Option<AttemptRef>,
    ) -> Result<(String, EngineMemoryRequest), ProviderError> {
        let invalid = ProviderError::UnmediatedRequest;
        let id = frame
            .get("id")
            .and_then(Value::as_str)
            .filter(|id| valid_perception_id(id))
            .ok_or(invalid.clone())?;
        let call = self.pending.as_ref().ok_or(invalid.clone())?;
        let params = frame
            .get("params")
            .and_then(Value::as_object)
            .ok_or(invalid.clone())?;
        if frame.get("jsonrpc").and_then(Value::as_str) != Some("2.0")
            || frame.get("method").and_then(Value::as_str) != Some("aelia/memory-investigate")
            || params.len() != 3
            || current_session != Some(request.session_id.as_str())
            || active != Some(request.attempt)
            || params.get("sessionId").and_then(Value::as_str) != current_session
            || params.get("callId").and_then(Value::as_str) != Some(call.call_id.as_str())
            || params.get("query").and_then(Value::as_str) != Some(call.query.as_str())
            || call.result.is_some()
            || self.used_requests.iter().any(|used| used == id)
        {
            return Err(invalid);
        }
        self.used_requests.push(id.into());
        Ok((
            id.into(),
            EngineMemoryRequest {
                attempt: request.attempt,
                session_id: request.session_id.clone(),
                call_id: call.call_id.clone(),
                query: call.query.clone(),
            },
        ))
    }
}

fn encode_memory_evidence(
    items: &[aelia_domain::EngineMemoryEvidence],
    include_reviews: bool,
) -> Result<Value, EngineMemoryOutcome> {
    if items.is_empty() || items.len() > MemoryReadBudget::MAX_ITEMS {
        return Err(EngineMemoryOutcome::Unavailable);
    }
    let mut evidence = Vec::with_capacity(items.len());
    let mut remaining = MAX_MEMORY_RESULT_BYTES;
    for item in items {
        let source = &item.provenance;
        if item.text.trim().is_empty()
            || !valid_perception_id(&source.source_id)
            || !valid_perception_id(&source.scope)
            || source.source_revision == 0
        {
            return Err(EngineMemoryOutcome::Unavailable);
        }
        let mut text = if include_reviews {
            item.render_metadata()
        } else {
            item.time.render()
        }
        .unwrap_or_default();
        remaining = remaining
            .checked_sub(item.text.len().saturating_add(text.len()))
            .ok_or(EngineMemoryOutcome::BudgetExhausted)?;
        text.push_str(&item.text);
        evidence.push(json!({"text": text, "provenance": {
            "source_id": source.source_id, "source_revision": source.source_revision.to_string(),
            "deletion_generation": source.deletion_generation.to_string(), "scope": source.scope,
        }}));
    }
    let result = json!({"status":"evidence","evidence":evidence});
    if result.to_string().len() > MAX_MEMORY_RESULT_BYTES {
        return Err(EngineMemoryOutcome::BudgetExhausted);
    }
    Ok(result)
}

fn memory_result(outcome: EngineMemoryOutcome) -> Value {
    let status = match outcome {
        EngineMemoryOutcome::Evidence(items) => {
            let mut encoded = encode_memory_evidence(&items, true);
            if matches!(encoded, Err(EngineMemoryOutcome::BudgetExhausted))
                && items.iter().any(|item| !item.reviews.is_empty())
            {
                encoded = encode_memory_evidence(&items, false);
            }
            return encoded.unwrap_or_else(memory_result);
        }
        EngineMemoryOutcome::Empty => "empty",
        EngineMemoryOutcome::Denied => "denied",
        EngineMemoryOutcome::Unavailable => "unavailable",
        EngineMemoryOutcome::StaleAttempt => "stale_attempt",
        EngineMemoryOutcome::Deadline => "deadline",
        EngineMemoryOutcome::BudgetExhausted => "budget_exhausted",
    };
    json!({"status":status,"evidence":[]})
}

impl DshSessionClient {
    pub(super) fn answer_memory_request(
        &mut self,
        frame: &Value,
        request: &EngineRequest,
        deadline: Instant,
        bridge: &mut BridgeTurn,
        capabilities: &mut Option<&mut dyn CapabilitySink>,
    ) -> Result<(), ProviderError> {
        let (id, memory) = bridge.accept_request(
            frame,
            request,
            self.current_session.as_deref(),
            self.last_attempt,
        )?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        let remaining = remaining.min(MAX_MEMORY_WAIT);
        if remaining.is_zero() {
            return Err(ProviderError::Ambiguous);
        }
        let started = Instant::now();
        let outcome = capabilities
            .as_deref_mut()
            .map_or(EngineMemoryOutcome::Denied, |sink| {
                sink.investigate(memory, remaining)
            });
        if Instant::now() >= deadline {
            return Err(ProviderError::Ambiguous);
        }
        let result = memory_result(if started.elapsed() >= remaining {
            EngineMemoryOutcome::Deadline
        } else {
            outcome
        });
        self.send(&json!({"jsonrpc":"2.0","id":id,"result":result}))
            .map_err(|_| ProviderError::Ambiguous)?;
        bridge
            .pending
            .as_mut()
            .ok_or(ProviderError::UnmediatedRequest)?
            .result = Some(result);
        Ok(())
    }
}

#[cfg(test)]
mod bridge_tests {
    use super::*;
    use aelia_domain::{EngineMemoryEvidence, EntityId, MemorySourceTime, Provenance, TaskId};

    #[test]
    fn memory_result_preserves_the_wire_shape_and_budgets_canonical_source_time() {
        let mut item = EngineMemoryEvidence {
            text: "Irin reported the latch was closed.".into(),
            provenance: Provenance {
                source_id: "fixture:17".into(),
                source_revision: 17,
                deletion_generation: 3,
                scope: "fixture-bank".into(),
            },
            time: MemorySourceTime::default(),
            reviews: Vec::new(),
        };
        let encode = |item| memory_result(EngineMemoryOutcome::Evidence(vec![item]));
        let mut expected = json!({"status":"evidence","evidence":[{
            "text":"Irin reported the latch was closed.",
            "provenance":{
                "source_id":"fixture:17","source_revision":"17","deletion_generation":"3",
                "scope":"fixture-bank",
            }
        }]});
        assert_eq!(encode(item.clone()), expected);
        let overhead = expected.to_string().len() - item.text.len();
        let time = MemorySourceTime {
            occurred_at_ms: Some(501),
            observed_at_ms: None,
            recorded_at_ms: Some(509),
        };
        item.time = time;
        expected["evidence"][0]["text"] = json!(concat!(
            "Canonical source times (Unix ms UTC, not index times): occurred_at=501, ",
            "observed_at=unknown, recorded_at=509. These date the source event, not every claim it contains.\n",
            "Irin reported the latch was closed."
        ));
        assert_eq!(encode(item.clone()), expected);
        item.text = "x".repeat(MAX_MEMORY_RESULT_BYTES - overhead);
        item.time = MemorySourceTime::default();
        assert_eq!(
            encode(item.clone()).to_string().len(),
            MAX_MEMORY_RESULT_BYTES
        );
        item.time = time;
        assert_eq!(
            encode(item),
            json!({"status":"budget_exhausted","evidence":[]})
        );
    }

    #[test]
    fn memory_result_carries_source_complete_reviews_without_displacing_exact_text() {
        use aelia_domain::{
            BeliefConfidence, BeliefConfidenceMethod, BeliefReason, BeliefReview, BeliefStatus,
            BeliefValidity, RecalledBeliefReview,
        };

        let provenance = Provenance {
            source_id: "fixture:17".into(),
            source_revision: 17,
            deletion_generation: 0,
            scope: "fixture-bank".into(),
        };
        let mut item = EngineMemoryEvidence {
            text: "Irin reported \"closed\".\n".into(),
            provenance: provenance.clone(),
            time: MemorySourceTime {
                occurred_at_ms: None,
                observed_at_ms: Some(501),
                recorded_at_ms: Some(509),
            },
            reviews: vec![RecalledBeliefReview {
                belief_id: "latch-review".into(),
                revision: 2,
                status: BeliefStatus::Contested,
                outside_validity_window: true,
                review: BeliefReview {
                    reason: BeliefReason::ContradictoryReports,
                    validity: BeliefValidity {
                        valid_from_ms: Some(500),
                        valid_to_ms: Some(600),
                    },
                    reviewed_at_ms: Some(550),
                    confidence: BeliefConfidence::Disputed,
                    confidence_method: Some(BeliefConfidenceMethod::EvidenceReviewV1),
                },
                supporting: vec![provenance.clone()],
                contradicting: vec![Provenance {
                    source_id: "fixture:18".into(),
                    source_revision: 18,
                    ..provenance.clone()
                }],
            }],
        };
        let counter = EngineMemoryEvidence {
            text: "Lee reported \"open\".".into(),
            provenance: item.reviews[0].contradicting[0].clone(),
            time: item.time,
            reviews: Vec::new(),
        };
        let encode =
            |item| memory_result(EngineMemoryOutcome::Evidence(vec![item, counter.clone()]));
        let result = encode(item.clone());
        assert_eq!(result["status"], "evidence");
        let text = result["evidence"][0]["text"].as_str().unwrap();
        assert!(text.starts_with("Canonical source times "));
        let review_line = text.lines().nth(1).unwrap();
        let reviews: Value = serde_json::from_str(review_line.split_once(": ").unwrap().1).unwrap();
        assert!(review_line.contains("not verified facts"));
        assert_eq!(reviews[0]["status"], "contested");
        assert_eq!(reviews[0]["review"]["confidence"], "disputed");
        assert_eq!(reviews[0]["review"]["valid_to_ms"], 600);
        assert_eq!(reviews[0]["review"]["reviewed_at_ms"], 550);
        assert_eq!(reviews[0]["outside_validity_window"], true);
        assert_eq!(reviews[0]["supporting"][0]["source_id"], "fixture:17");
        assert_eq!(reviews[0]["contradicting"][0]["source_id"], "fixture:18");
        assert!(reviews[0].get("proposition").is_none());
        assert!(text.ends_with(&item.text));
        assert_eq!(result["evidence"][0]["provenance"]["source_revision"], "17");
        let with_quotes = result.to_string().len();
        item.text
            .push_str(&"x".repeat(MAX_MEMORY_RESULT_BYTES - with_quotes));
        let exact = encode(item.clone());
        assert_eq!(exact.to_string().len(), MAX_MEMORY_RESULT_BYTES);
        assert!(
            exact["evidence"][0]["text"]
                .as_str()
                .unwrap()
                .contains(review_line)
        );

        item.text.push('x');
        let stripped = encode(item.clone());
        let mut no_review = item.clone();
        no_review.reviews.clear();
        assert_eq!(stripped, encode(no_review));
        assert!(
            stripped["evidence"][0]["text"]
                .as_str()
                .unwrap()
                .ends_with(&item.text)
        );
        item.text
            .push_str(&"x".repeat(MAX_MEMORY_RESULT_BYTES - stripped.to_string().len() + 1));
        assert_eq!(
            encode(item),
            json!({"status":"budget_exhausted","evidence":[]})
        );
    }

    fn request() -> EngineRequest {
        EngineRequest {
            attempt: AttemptRef {
                task_id: TaskId(5),
                attempt_id: 2,
                fence: 3,
            },
            entity: EntityId::new("fixture"),
            session_id: "bridge-session".into(),
            system_prompt: Some("test rules".into()),
            prompt: "test".into(),
            context_ref: "bridge:2".into(),
            identity_revision: 2,
            state_revision: 2,
            deadline_unix_ms: u64::MAX,
            max_output_tokens: 256,
        }
    }

    fn call(id: &str, name: &str, arguments: &str) -> Value {
        json!({"data":{"turn":1,"step":1,"callId":id,"name":name,"arguments":arguments}})
    }

    fn callback(id: &str, call_id: &str) -> Value {
        json!({"jsonrpc":"2.0","id":id,"method":"aelia/memory-investigate","params":{
            "callId":call_id,"sessionId":"bridge-session","query":"recall"
        }})
    }

    fn observed(bridge: &mut BridgeTurn, id: &str) -> Result<(), ProviderError> {
        bridge.observe_tool(&call(id, MEMORY_TOOL, r#"{"query":"recall"}"#), "tool/call")
    }

    fn result(id: &str, step: u64, result: &Value) -> Value {
        json!({"data":{"turn":1,"step":step,"message":{"toolCallId":id,"content":[{
            "type":"text","text":result.to_string()
        }]}}})
    }

    #[test]
    fn memory_bridge_requires_exact_callback_and_task_fence() {
        let request = request();
        let mut bridge = BridgeTurn::default();
        let expected = callback("rpc-1", "call-1");
        let active = Some(request.attempt);
        let sid = Some(request.session_id.as_str());
        assert_eq!(
            bridge
                .accept_request(&expected, &request, sid, active)
                .err(),
            Some(ProviderError::UnmediatedRequest)
        );
        observed(&mut bridge, "call-1").unwrap();
        for (path, value) in [
            ("/method", json!("approval/request")),
            ("/id", json!(1)),
            ("/params/sessionId", json!("other-session")),
            ("/params/callId", json!("other-call")),
            ("/params/query", json!("different query")),
            (
                "/params",
                json!({"callId":"call-1","sessionId":"bridge-session","query":"recall","bank":"other"}),
            ),
        ] {
            let mut wrong = expected.clone();
            *wrong.pointer_mut(path).unwrap() = value;
            assert_eq!(
                bridge.accept_request(&wrong, &request, sid, active).err(),
                Some(ProviderError::UnmediatedRequest),
                "{path}"
            );
        }
        for stale in [
            None,
            Some(AttemptRef {
                fence: 4,
                ..request.attempt
            }),
            Some(AttemptRef {
                attempt_id: 1,
                ..request.attempt
            }),
        ] {
            assert_eq!(
                bridge.accept_request(&expected, &request, sid, stale).err(),
                Some(ProviderError::UnmediatedRequest)
            );
        }
        assert_eq!(
            bridge
                .accept_request(&expected, &request, Some("old-session"), active)
                .err(),
            Some(ProviderError::UnmediatedRequest)
        );
        let (id, admitted) = bridge
            .accept_request(&expected, &request, sid, active)
            .unwrap();
        assert_eq!(id, "rpc-1");
        assert_eq!(admitted.attempt, request.attempt);
        assert_eq!(admitted.session_id, request.session_id);
        assert_eq!(admitted.call_id, "call-1");
        assert_eq!(admitted.query, "recall");
        assert_eq!(
            bridge
                .accept_request(&expected, &request, sid, active)
                .err(),
            Some(ProviderError::UnmediatedRequest)
        );
        let denial = memory_result(EngineMemoryOutcome::Denied);
        bridge.pending.as_mut().unwrap().result = Some(denial.clone());
        assert_eq!(
            bridge
                .accept_request(&callback("rpc-2", "call-1"), &request, sid, active)
                .err(),
            Some(ProviderError::UnmediatedRequest)
        );
        bridge
            .observe_tool(&result("call-1", 1, &denial), "tool/result")
            .unwrap();
        assert_eq!(
            observed(&mut bridge, "call-1"),
            Err(ProviderError::UnmediatedRequest)
        );
        observed(&mut bridge, "call-2").unwrap();
        assert_eq!(
            bridge
                .accept_request(&callback("rpc-1", "call-2"), &request, sid, active)
                .err(),
            Some(ProviderError::UnmediatedRequest)
        );
    }

    #[test]
    fn memory_bridge_refuses_unexpected_tools_and_argument_or_call_overflow() {
        let mut bridge = BridgeTurn::default();
        let oversized = json!({"query":"é".repeat(MAX_MEMORY_QUERY_BYTES / 2 + 1)}).to_string();
        for (name, args) in [
            ("bash", r#"{"query":"recall"}"#),
            (MEMORY_TOOL, r#"{"query":"recall","scope":"other"}"#),
            (MEMORY_TOOL, r#"{"query":"a","query":"b"}"#),
            (MEMORY_TOOL, r#"{"query":"  "}"#),
            (MEMORY_TOOL, oversized.as_str()),
        ] {
            assert_eq!(
                bridge.observe_tool(&call("call-1", name, args), "tool/call"),
                Err(ProviderError::UnmediatedRequest)
            );
            assert!(bridge.pending.is_none());
        }
        let empty = memory_result(EngineMemoryOutcome::Empty);
        for index in 0..MAX_MEMORY_CALLS {
            let id = format!("call-{index}");
            observed(&mut bridge, &id).unwrap();
            assert_eq!(
                observed(&mut bridge, "parallel-call"),
                Err(ProviderError::UnmediatedRequest)
            );
            bridge.pending.as_mut().unwrap().result = Some(empty.clone());
            bridge
                .observe_tool(&result(&id, 1, &empty), "tool/result")
                .unwrap();
        }
        assert_eq!(
            observed(&mut bridge, "too-many"),
            Err(ProviderError::UnmediatedRequest)
        );
    }

    #[test]
    fn memory_bridge_rejects_late_missing_or_mismatched_native_results() {
        let denial = memory_result(EngineMemoryOutcome::Denied);
        let mut failed = result("call-1", 1, &denial);
        failed["data"]["message"]["isError"] = json!(true);
        for wrong in [
            result("old-call", 1, &denial),
            result("call-1", 2, &denial),
            result("call-1", 1, &memory_result(EngineMemoryOutcome::Empty)),
            failed,
        ] {
            let mut bridge = BridgeTurn::default();
            assert_eq!(
                bridge.observe_tool(&wrong, "tool/result"),
                Err(ProviderError::UnmediatedRequest)
            );
            observed(&mut bridge, "call-1").unwrap();
            bridge.pending.as_mut().unwrap().result = Some(denial.clone());
            assert_eq!(
                bridge.observe_tool(&wrong, "tool/result"),
                Err(ProviderError::UnmediatedRequest)
            );
            assert_eq!(
                bridge.observe_tool(&result("call-1", 1, &denial), "tool/result"),
                Err(ProviderError::UnmediatedRequest)
            );
        }
        let mut bridge = BridgeTurn::default();
        observed(&mut bridge, "call-1").unwrap();
        assert_eq!(
            bridge.observe_tool(&result("call-1", 1, &denial), "tool/result"),
            Err(ProviderError::UnmediatedRequest)
        );
    }
}
