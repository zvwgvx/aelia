use aelia::runtime::controller::{
    Controller, ControllerConfig, ControllerError, DisabledEngine, LocalSubmission, TaskMemorySink,
};
use aelia::runtime::perception::PerceptionGateway;
#[path = "support/engine.rs"]
mod engine;
mod support;
use aelia_core::{
    memory::investigation::{
        InvestigationError, InvestigationPlan, InvestigationProbe, InvestigationStop, investigate,
    },
    ports::memory::MemoryKernel,
};
use aelia_domain::{
    ActorId, AttemptRef, Audience, CanonicalCommand, CapabilitySink, CognitionConfig, CommitError,
    DecisionOutcome, DecisionReason, EngineCancelStatus, EngineCapabilities, EngineHealth,
    EngineMemoryOutcome, EngineMemoryRequest, EnginePort, EngineRequest, EngineResult, EntityId,
    ExecutionBudget, MemoryBinding, MemoryOperationStatus, MemoryReadBudget, MemorySourceTime,
    ParticipationDecision, Provenance, ProviderError, RecalledEvidence, ReflectionProposal,
    Retention, TaskCommand, TaskOutcome, TaskState,
};
use aelia_infra::storage::{MemoryJobResult, ParticipationCommit, SqliteStore};
use std::cell::Cell;
use std::time::Duration;

const INITIAL: &str = "Rafa's ferry hold seal report";
const GAP: &str = "Did another observer inspect the ferry hold seal?";
const COUNTER: &str = "Lei reported the ferry hold seal broken";

fn plan<'a>(gap_queries: &'a [&'a str]) -> InvestigationPlan<'a> {
    InvestigationPlan {
        initial_query: INITIAL,
        gap_queries,
        counterevidence_query: COUNTER,
        evidence_budget: MemoryReadBudget {
            max_items: 6,
            max_bytes: 180,
            ..MemoryReadBudget::EXTENDED
        },
        max_wall_ms: 1_000,
    }
}

fn binding() -> MemoryBinding {
    MemoryBinding {
        bank: "room".into(),
        conversation: None,
        revision: 1,
    }
}

fn item(id: &str, revision: u64, text: &str) -> RecalledEvidence {
    RecalledEvidence {
        bank_id: "room".into(),
        text: text.into(),
        provenance: Provenance {
            source_id: id.into(),
            source_revision: revision,
            deletion_generation: 0,
            scope: "room".into(),
        },
        provider_id: None,
    }
}

#[test]
fn a_gap_without_new_evidence_does_not_skip_the_counterevidence_search() {
    let initial = item("rafa", 1, "Rafa reported intact");
    let contradictory = item("lei", 2, "Lei reported broken");
    let mut calls = Vec::new();
    let report = investigate(&binding(), plan(&[GAP]), |query, budget| {
        calls.push((query, budget));
        Ok(match query {
            INITIAL | GAP => vec![initial.clone()],
            COUNTER => vec![initial.clone(), contradictory.clone()],
            _ => panic!("query outside the plan"),
        })
    })
    .unwrap();
    assert_eq!(report.stop, InvestigationStop::PlanComplete);
    assert_eq!(report.evidence, [initial, contradictory]);
    assert_eq!(
        report
            .steps
            .iter()
            .map(|step| (step.probe, step.new_sources))
            .collect::<Vec<_>>(),
        [
            (InvestigationProbe::Initial, 1),
            (InvestigationProbe::Gap, 0),
            (InvestigationProbe::Counterevidence, 1)
        ]
    );
    assert_eq!(
        calls.iter().map(|call| call.0).collect::<Vec<_>>(),
        [INITIAL, GAP, COUNTER]
    );
    assert_eq!(calls[0].1.max_items, 2);
    assert_eq!(calls[0].1.max_bytes, 60);
    assert_eq!(
        calls
            .iter()
            .map(|call| call.1.max_recall_tokens)
            .collect::<Vec<_>>(),
        [5461, 5461, 5462]
    );
    assert_eq!(
        calls[1].1.max_bytes,
        (180 - "rafa".len() - "Rafa reported intact".len()) / 2
    );
}

#[test]
fn investigation_deduplicates_sources_and_stops_on_no_gain() {
    let owned = item("one", 1, "one relevant report");
    let mut calls = 0;
    let report = investigate(&binding(), plan(&[]), |_, _| {
        calls += 1;
        Ok(vec![owned.clone()])
    })
    .unwrap();
    assert_eq!(report.stop, InvestigationStop::NoGain);
    assert_eq!(calls, 2);
    assert_eq!(report.evidence, [owned]);
}

#[test]
fn a_revoked_read_discards_earlier_evidence_and_stops() {
    let mut calls = Vec::new();
    let result = investigate(&binding(), plan(&[GAP]), |query, _| {
        calls.push(query);
        if query == INITIAL {
            Ok(vec![item("one", 1, "must not escape after revocation")])
        } else {
            Err(InvestigationError::Provider(ProviderError::StaleAttempt))
        }
    });
    assert!(matches!(
        result,
        Err(InvestigationError::Provider(ProviderError::StaleAttempt))
    ));
    assert_eq!(calls, [INITIAL, GAP]);
}

#[test]
fn investigation_does_not_return_foreign_rows_or_exceed_caller_budget() {
    let mut foreign = item("foreign", 1, "foreign evidence");
    foreign.provenance.scope = "another-room".into();
    let own = item("one", 1, "one fact");
    let huge = item("huge", 1, &"x".repeat(181));
    let beyond_read_limit = item("excluded", 1, "extra");
    let report = investigate(&binding(), plan(&[]), |query, _| {
        Ok(if query == INITIAL {
            vec![
                foreign.clone(),
                huge.clone(),
                own.clone(),
                beyond_read_limit.clone(),
            ]
        } else {
            Vec::new()
        })
    })
    .unwrap();
    assert_eq!(report.evidence, [own]);
    assert_eq!(report.steps.len(), 2);
}

#[test]
fn investigation_validates_the_whole_plan_before_reading() {
    for invalid in [
        plan(&[GAP, GAP]),
        plan(&[GAP, "another probe", "more than four reads"]),
        plan(&["  "]),
        InvestigationPlan {
            evidence_budget: MemoryReadBudget {
                max_items: 1,
                max_bytes: 180,
                ..MemoryReadBudget::EXTENDED
            },
            ..plan(&[])
        },
        InvestigationPlan {
            evidence_budget: MemoryReadBudget {
                max_recall_tokens: 1,
                ..MemoryReadBudget::EXTENDED
            },
            ..plan(&[])
        },
    ] {
        assert!(matches!(
            investigate(&binding(), invalid, |_, _| panic!(
                "invalid plan read memory"
            )),
            Err(InvestigationError::Provider(ProviderError::InvalidRequest))
        ));
    }
}

#[test]
fn controller_checks_current_provenance_and_reuses_the_running_attempt() {
    let (controller, attempt, mut evidence) = running_investigation(true);
    let second = evidence.pop().unwrap();
    let first = evidence.pop().unwrap();
    let mut stale = second.clone();
    stale.provenance.deletion_generation += 1;
    let mut foreign = second.clone();
    foreign.provenance.scope = "other".into();
    let mut extracted = first.clone();
    extracted.text = "The seal was verified intact on December 16.".into();
    extracted.provider_id = Some("provider-extract".into());
    let before = controller.store().head().unwrap();
    let mut calls = Vec::new();
    let report = controller
        .investigate_memory_plan(
            attempt,
            &mut ReadFixture::local(|query: &str, _: MemoryReadBudget, time: Duration| {
                calls.push((query.to_owned(), time));
                Ok(match query {
                    INITIAL => vec![extracted.clone(), stale.clone()],
                    GAP => vec![first.clone(), foreign.clone()],
                    COUNTER => vec![first.clone(), second.clone()],
                    _ => panic!("unexpected recall"),
                })
            }),
            &binding(),
            plan(&[GAP]),
            || 100,
        )
        .unwrap();
    assert_eq!(report.stop, InvestigationStop::PlanComplete);
    assert_eq!(report.steps[1].new_sources, 0);
    assert_eq!(report.evidence, [first, second]);
    assert_eq!(
        calls
            .iter()
            .map(|(query, _)| query.as_str())
            .collect::<Vec<_>>(),
        [INITIAL, GAP, COUNTER]
    );
    assert!(
        calls
            .iter()
            .all(|(_, time)| !time.is_zero() && *time <= Duration::from_millis(50))
    );
    assert_eq!(controller.store().head().unwrap(), before);
    assert_eq!(
        controller.store().task_state(attempt.task_id).unwrap(),
        Some(TaskState::Running)
    );
}

#[test]
fn controller_deadline_discards_partial_evidence_and_stops_reading() {
    let (controller, attempt, evidence) = running_investigation(true);
    let clock = Cell::new(100);
    let mut calls = Vec::new();
    let result = controller.investigate_memory_plan(
        attempt,
        &mut ReadFixture::local(|query: &str, _: MemoryReadBudget, time: Duration| {
            calls.push((query.to_owned(), time));
            if query == INITIAL {
                clock.set(105);
                Ok(vec![evidence[0].clone()])
            } else {
                clock.set(110);
                Err(ProviderError::Unavailable)
            }
        }),
        &binding(),
        InvestigationPlan {
            max_wall_ms: 10,
            ..plan(&[GAP])
        },
        || clock.get(),
    );
    assert!(matches!(result, Err(InvestigationError::Deadline)));
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].0, INITIAL);
    assert!(calls[0].1 > Duration::ZERO && calls[0].1 <= Duration::from_millis(10));
    assert_eq!(calls[1], (GAP.into(), Duration::from_millis(5)));
}

#[test]
fn controller_refuses_ungranted_cancelled_or_expired_attempts_before_recall() {
    let (controller, attempt, _) = running_investigation(false);
    let mut memory = ReadFixture::local(|_: &str, _: MemoryReadBudget, _: Duration| {
        panic!("unauthorized provider read")
    });
    assert!(matches!(
        controller.investigate_memory_plan(attempt, &mut memory, &binding(), plan(&[]), || 100),
        Err(InvestigationError::Provider(ProviderError::ScopeDenied))
    ));

    let (mut controller, attempt, _) = running_investigation(true);
    assert!(matches!(
        controller.investigate_memory_plan(attempt, &mut memory, &binding(), plan(&[]), || 150),
        Err(InvestigationError::Deadline)
    ));
    controller.cancel_cognition(attempt.task_id).unwrap();
    assert!(matches!(
        controller.investigate_memory_plan(attempt, &mut memory, &binding(), plan(&[]), || 100),
        Err(InvestigationError::Provider(ProviderError::StaleAttempt))
    ));
}

fn bridge_request(controller: &Controller<DisabledEngine>, attempt: AttemptRef) -> EngineRequest {
    let record = controller.store().task(attempt.task_id).unwrap().unwrap();
    let context = record.context.unwrap();
    EngineRequest {
        attempt,
        session_id: "test-session".into(),
        system_prompt: Some("synthetic rules".into()),
        entity: controller.store().entity().clone(),
        context_ref: context.context_ref.unwrap(),
        identity_revision: context.identity_revision,
        state_revision: context.state_revision,
        deadline_unix_ms: record.deadline,
        max_output_tokens: context.budget.max_output_tokens,
        prompt: "synthetic".into(),
    }
}

fn callback(attempt: AttemptRef, id: &str) -> EngineMemoryRequest {
    EngineMemoryRequest {
        attempt,
        session_id: "test-session".into(),
        call_id: id.into(),
        query: INITIAL.into(),
    }
}

#[test]
fn mediated_recall_preserves_current_lineage_and_shares_attempt_budget() {
    let (controller, attempt, evidence) = running_investigation(true);
    let request = bridge_request(&controller, attempt);
    let expected = evidence[0].clone();
    let mut exact = expected.clone();
    exact.text = "Rafa verified the seal was intact on December 16, 2026".into();
    let mut stale = evidence[1].clone();
    stale.provenance.deletion_generation += 1;
    let mut foreign = evidence[1].clone();
    foreign.provenance.scope = "foreign".into();
    let (sent, reads) = std::sync::mpsc::channel();
    let mut sink = TaskMemorySink::new(
        controller,
        ReadFixture::local(
            move |query: &str, budget: MemoryReadBudget, timeout: Duration| {
                assert_eq!(query, INITIAL);
                assert!(!timeout.is_zero() && timeout <= Duration::from_millis(50));
                sent.send(budget).unwrap();
                Ok(vec![
                    stale.clone(),
                    foreign.clone(),
                    exact.clone(),
                    exact.clone(),
                ])
            },
        ),
        binding(),
        &request,
        MemoryReadBudget::EXTENDED,
        || 100,
    )
    .unwrap();
    let limit = Duration::from_millis(50);
    let wrong = EngineMemoryRequest {
        session_id: "foreign".into(),
        ..callback(attempt, "call-1")
    };
    assert!(matches!(
        sink.investigate(wrong, limit),
        EngineMemoryOutcome::StaleAttempt
    ));
    let stale = AttemptRef {
        fence: attempt.fence + 1,
        ..attempt
    };
    assert!(matches!(
        sink.investigate(callback(stale, "call-1"), limit),
        EngineMemoryOutcome::StaleAttempt
    ));
    let result = sink.investigate(callback(attempt, "call-1"), limit);
    let EngineMemoryOutcome::Evidence(result) = result else {
        panic!("current evidence was not returned");
    };
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].provenance, expected.provenance);
    assert_eq!(result[0].text, expected.text);
    let source_time = result[0].time;
    assert!(source_time.recorded_at_ms.is_some_and(|ms| ms > 2));
    assert_eq!(
        source_time,
        MemorySourceTime {
            recorded_at_ms: source_time.recorded_at_ms,
            ..MemorySourceTime::default()
        }
    );
    assert!(matches!(
        sink.investigate(callback(attempt, "call-1"), limit),
        EngineMemoryOutcome::Denied
    ));
    assert!(matches!(
        sink.investigate(callback(attempt, "call-2"), limit),
        EngineMemoryOutcome::Empty
    ));
    assert!(matches!(
        sink.investigate(callback(attempt, "call-3"), limit),
        EngineMemoryOutcome::BudgetExhausted
    ));
    let reads: Vec<_> = reads.try_iter().collect();
    assert_eq!(reads.len(), 2);
    assert!(reads.iter().all(|budget| budget.max_recall_tokens == 8_192));
    assert_eq!(reads[1].max_items, reads[0].max_items - 1);
}

#[test]
fn mediated_recall_charges_canonical_time_against_the_shared_byte_budget() {
    let (controller, attempt, evidence) = running_investigation(true);
    let request = bridge_request(&controller, attempt);
    let binding = binding();
    let measure = |entry: &RecalledEvidence| {
        let canonical = controller
            .store()
            .current_memory_source(&binding, &entry.provenance)
            .unwrap()
            .unwrap();
        canonical.approved_text.len()
            + entry.provenance.source_id.len()
            + canonical.time.render().unwrap().len()
    };
    let first_bytes = measure(&evidence[0]);
    let second_bytes = measure(&evidence[1]);
    let total = first_bytes + second_bytes - 1;
    let (sent, reads) = std::sync::mpsc::channel();
    let mut sink = TaskMemorySink::new(
        controller,
        ReadFixture::local(move |_: &str, budget: MemoryReadBudget, _: Duration| {
            let call = usize::from(budget.max_bytes < total);
            sent.send(budget.max_bytes).unwrap();
            Ok(vec![evidence[call].clone()])
        }),
        binding,
        &request,
        MemoryReadBudget {
            max_bytes: total,
            ..MemoryReadBudget::EXTENDED
        },
        || 100,
    )
    .unwrap();
    let timeout = Duration::from_millis(50);
    assert!(matches!(
        sink.investigate(callback(attempt, "call-1"), timeout),
        EngineMemoryOutcome::Evidence(items) if items.len() == 1 && items[0].text == "Rafa reported intact"
    ));
    assert!(matches!(
        sink.investigate(callback(attempt, "call-2"), timeout),
        EngineMemoryOutcome::Empty
    ));
    assert_eq!(
        reads.try_iter().collect::<Vec<_>>(),
        [total, second_bytes - 1]
    );
}

#[test]
fn mediated_recall_separates_ungranted_and_late_results() {
    let (controller, attempt, _) = running_investigation(false);
    let request = bridge_request(&controller, attempt);
    let mut denied = TaskMemorySink::new(
        controller,
        ReadFixture::local(|_: &str, _: MemoryReadBudget, _: Duration| {
            panic!("ungranted provider access")
        }),
        binding(),
        &request,
        MemoryReadBudget::RECALL,
        || 100,
    )
    .unwrap();
    assert!(matches!(
        denied.investigate(callback(attempt, "call-1"), Duration::from_millis(50)),
        EngineMemoryOutcome::Denied
    ));

    let (controller, attempt, evidence) = running_investigation(true);
    let request = bridge_request(&controller, attempt);
    let clock = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(100));
    use std::sync::atomic::Ordering::Relaxed;
    let provider_clock = clock.clone();
    let mut sink = TaskMemorySink::new(
        controller,
        ReadFixture::local(move |_: &str, _: MemoryReadBudget, _: Duration| {
            provider_clock.store(150, Relaxed);
            Ok(evidence.clone())
        }),
        binding(),
        &request,
        MemoryReadBudget::RECALL,
        move || clock.load(Relaxed),
    )
    .unwrap();
    assert!(matches!(
        sink.investigate(callback(attempt, "call-1"), Duration::from_millis(50)),
        EngineMemoryOutcome::Deadline
    ));
}

struct MediatedEngine<F>(F);

impl<F> EnginePort for MediatedEngine<F>
where
    F: FnMut(&EngineRequest, &mut dyn CapabilitySink) -> Result<EngineResult, ProviderError>,
{
    fn capabilities(&self) -> EngineCapabilities {
        engine::contract_capabilities()
    }

    fn prepare_session(&mut self, _: &EngineRequest) -> Result<Option<String>, ProviderError> {
        Ok(Some("test-session".into()))
    }

    fn execute(&mut self, _: &EngineRequest) -> Result<EngineResult, ProviderError> {
        panic!("attempt-local capability sink was not installed")
    }

    fn execute_with_capabilities(
        &mut self,
        request: &EngineRequest,
        sink: &mut dyn CapabilitySink,
    ) -> Result<EngineResult, ProviderError> {
        (self.0)(request, sink)
    }

    fn cancel(&mut self, _: AttemptRef) -> Result<EngineCancelStatus, ProviderError> {
        Ok(EngineCancelStatus::NoPerTurnCancel)
    }

    fn health(&self) -> Result<EngineHealth, ProviderError> {
        Ok(EngineHealth::Ready)
    }
}

#[test]
fn coordinator_native_recall_requires_an_admitted_local_turn_and_filters_lineage() {
    use std::sync::mpsc;
    use std::time::Instant;
    let entity = EntityId::new("investigation");
    let dir = support::private_temp();
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let evidence = seed_memory(&mut store);
    let removed_text = "A third observer reported no seal.";
    let removed_seq = store
        .commit(&CanonicalCommand::Experience {
            key: "retracted".into(),
            source: "fixture".into(),
            text: removed_text.into(),
            retention: Retention::IndexEligible,
        })
        .unwrap()
        .sequence
        .unwrap();
    let job = store.claim_memory_job(&binding(), 2, 100).unwrap().unwrap();
    let removed = RecalledEvidence {
        bank_id: binding().bank,
        text: removed_text.into(),
        provenance: job.provenance().clone(),
        provider_id: None,
    };
    store
        .finish_memory_job(
            job,
            MemoryJobResult::Retain {
                operation_ref: "retracted-operation".into(),
                status: MemoryOperationStatus::Completed,
            },
            3,
        )
        .unwrap();
    assert!(
        store
            .memory_evidence_current(&binding(), &removed.provenance)
            .unwrap()
    );
    store.suppress_source(removed_seq).unwrap();
    assert!(
        !store
            .memory_evidence_current(&binding(), &removed.provenance)
            .unwrap()
    );
    let exact = evidence[0].clone();
    let contradicting = evidence[1].clone();
    let mut stale = contradicting.clone();
    stale.provenance.deletion_generation += 1;
    let mut foreign = exact.clone();
    foreign.bank_id = "foreign".into();
    let (seen, reads) = mpsc::channel();
    let expected = exact.provenance.clone();
    let expected_contradiction = contradicting.provenance.clone();
    let provider = ReadFixture::local(
        move |query: &str, budget: MemoryReadBudget, timeout: Duration| {
            assert!(timeout > Duration::ZERO && timeout <= Duration::from_secs(2));
            seen.send(budget).unwrap();
            Ok(match query {
                INITIAL => vec![stale.clone(), foreign.clone(), exact.clone(), exact.clone()],
                COUNTER => {
                    let mut summary = contradicting.clone();
                    summary.text = "All witnesses agreed.".into();
                    vec![exact.clone(), removed.clone(), stale.clone(), summary]
                }
                _ => panic!("unexpected recall query"),
            })
        },
    );
    let engine = MediatedEngine(
        move |request: &EngineRequest, sink: &mut dyn CapabilitySink| {
            let remaining = Duration::from_secs(2);
            let wrong = EngineMemoryRequest {
                session_id: "another-session".into(),
                ..callback(request.attempt, "call-1")
            };
            assert!(matches!(
                sink.investigate(wrong, remaining),
                EngineMemoryOutcome::StaleAttempt
            ));
            let actual = sink.investigate(callback(request.attempt, "call-1"), remaining);
            let EngineMemoryOutcome::Evidence(actual) = actual else {
                panic!("admitted attempt did not receive evidence");
            };
            assert_eq!(actual.len(), 1);
            assert_eq!(actual[0].provenance, expected);
            assert!(matches!(
                sink.investigate(callback(request.attempt, "call-1"), remaining),
                EngineMemoryOutcome::Denied
            ));
            let counter = EngineMemoryRequest {
                query: COUNTER.into(),
                ..callback(request.attempt, "call-2")
            };
            let EngineMemoryOutcome::Evidence(counter) = sink.investigate(counter, remaining)
            else {
                panic!("distinct current contradiction was not selected");
            };
            assert_eq!(counter.len(), 1);
            assert_eq!(counter[0].provenance, expected_contradiction);
            assert_eq!(counter[0].text, "Lei reported broken");
            assert!(matches!(
                sink.investigate(callback(request.attempt, "call-3"), remaining),
                EngineMemoryOutcome::BudgetExhausted
            ));
            Ok(engine::complete(request, "Rafa and Lei disagreed."))
        },
    );
    let mut gateway = PerceptionGateway::new(
        Controller::boot(ControllerConfig::new(entity.clone(), 5_000), store, engine).unwrap(),
    );
    gateway
        .register_local_memory_reads(binding(), MemoryReadBudget::EXTENDED, provider)
        .unwrap();
    let (control, runner) = gateway.start(|| 100, |_, _| {}).unwrap();
    let observed = control
        .submit_local(submission("observe", Some("other"), "weather report"))
        .unwrap()
        .recv_timeout(Duration::from_secs(2))
        .unwrap()
        .unwrap();
    assert_eq!(observed.decision.outcome, DecisionOutcome::Observe);
    assert!(observed.decision.grant_refs.is_empty());
    assert!(reads.try_recv().is_err());
    let result = control
        .submit_local(submission(
            "recall",
            Some("investigation"),
            "synthetic request",
        ))
        .unwrap()
        .recv_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap();
    assert_eq!(result.decision.grant_refs, vec!["memory:room:1"]);
    assert_eq!(
        result.local_output.as_deref(),
        Some("Rafa and Lei disagreed.")
    );
    let first = reads.try_recv().unwrap();
    let second = reads.try_recv().unwrap();
    assert_eq!(first.max_recall_tokens, 8_192);
    assert_eq!(second.max_recall_tokens, 8_192);
    assert_eq!(second.max_items, first.max_items - 1);
    assert!(reads.try_recv().is_err());
    control
        .drain(Instant::now() + Duration::from_millis(500))
        .unwrap();
    assert!(!runner.join().unwrap().engine_inflight);
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    assert_eq!(
        store.task_state(result.task_id.unwrap()).unwrap(),
        Some(TaskState::Succeeded)
    );
    assert_eq!(store.read_retained(result.sequence).unwrap(), None);
}

#[test]
fn reviewed_evidence_changes_scoped_recall_across_restarts() {
    use aelia::runtime::cognition::decision::{LocalAudience, LocalTopology};
    use aelia_domain::{BeliefStatus, BeliefUpdate, BeliefValidity, ConversationScope};
    use aelia_infra::storage::BeliefChange;
    use std::sync::mpsc;
    use std::time::Instant;

    let dir = support::private_temp();
    let entity = EntityId::new("review-observer");
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let scoped = |bank: &str, label: &str, audience: Audience| MemoryBinding {
        bank: bank.into(),
        conversation: Some(ConversationScope::local_chat(label, &audience).unwrap()),
        revision: 1,
    };
    let group = scoped("review-group", "yard", Audience::Group);
    let dyad = scoped(
        "review-dyad",
        "yard",
        Audience::Participant(ActorId::new("fern")),
    );
    let other = scoped("review-other", "loft", Audience::Group);
    for binding in [&group, &dyad, &other] {
        store.bind_memory(binding).unwrap();
    }
    let record = |store: &mut SqliteStore, binding: &MemoryBinding, speaker: &str, text: &str| {
        let sequence = store
            .commit(&CanonicalCommand::RetainScopedReport {
                key: format!("report-{speaker}-{}", binding.bank),
                binding: binding.clone(),
                speaker: ActorId::new(speaker),
                text: text.into(),
            })
            .unwrap()
            .sequence
            .unwrap();
        let job = store.claim_memory_job(binding, 1, 1_000).unwrap().unwrap();
        let source = job.provenance().clone();
        assert_eq!(source.source_revision, sequence);
        store
            .finish_memory_job(
                job,
                MemoryJobResult::Retain {
                    operation_ref: format!("index-{sequence}"),
                    status: MemoryOperationStatus::Completed,
                },
                2,
            )
            .unwrap();
        (
            sequence,
            RecalledEvidence {
                bank_id: binding.bank.clone(),
                text: "discard this provider paraphrase".into(),
                provenance: source,
                provider_id: None,
            },
        )
    };
    let (first, intact) = record(&mut store, &group, "reed", "The practice seal was intact.");
    let (second, broken) = record(&mut store, &group, "moss", "The practice seal was broken.");
    let (private_src, private) = record(&mut store, &dyad, "fern", "The spare tag was lilac.");
    let (_, foreign) = record(&mut store, &other, "clover", "The other tray was empty.");
    let adopted = store
        .review_scoped_report(&group, "yard-seal", 0, first, 10)
        .unwrap();
    store
        .review_scoped_report(&dyad, "private-tag", 0, private_src, 10)
        .unwrap();
    let head = store.head().unwrap();
    assert!(matches!(
        store.contest_scoped_report(&group, "yard-seal", 1, private_src, 12),
        Err(CommitError::InvalidInput)
    ));
    assert_eq!(store.head().unwrap(), head);
    assert_eq!(
        adopted.proposition.as_deref(),
        Some("reed reported: The practice seal was intact.")
    );

    let source = store
        .current_memory_source(&group, &intact.provenance)
        .unwrap()
        .unwrap();
    let raw_only = aelia_domain::EngineMemoryEvidence {
        text: source.approved_text,
        provenance: intact.provenance.clone(),
        time: source.time,
        reviews: Vec::new(),
    };
    let session =
        |store,
         phase: u64,
         expected: Option<BeliefStatus>,
         group_rows: Vec<RecalledEvidence>,
         group_max_bytes: Option<usize>| {
            let (seen, evidence) = mpsc::channel();
            let engine = MediatedEngine(
                move |request: &EngineRequest, sink: &mut dyn CapabilitySink| {
                    let result = sink.investigate(
                        callback(request.attempt, "recall-review"),
                        Duration::from_secs(2),
                    );
                    seen.send(result).unwrap();
                    Ok(engine::complete(request, "Fixture response."))
                },
            );
            let mut gateway = PerceptionGateway::new(
                Controller::boot_at(
                    ControllerConfig::new(entity.clone(), 5_000),
                    store,
                    engine,
                    phase,
                )
                .unwrap(),
            );
            let have_rows = !group_rows.is_empty();
            for (binding, items) in [
                (&group, group_rows),
                (&dyad, vec![private.clone()]),
                (&other, vec![foreign.clone()]),
            ] {
                let mut budget = MemoryReadBudget::EXTENDED;
                if binding == &group
                    && let Some(max_bytes) = group_max_bytes
                {
                    budget.max_bytes = max_bytes;
                }
                let provider = ReadFixture(
                    move |_: &str, budget: MemoryReadBudget, _: Duration| {
                        assert_eq!(budget.max_recall_tokens, 8192);
                        Ok(items.clone())
                    },
                    Some(binding.clone()),
                );
                gateway
                    .register_local_memory_reads(binding.clone(), budget, provider)
                    .unwrap();
            }
            let (control, runner) = gateway.start(move || phase, |_, _| {}).unwrap();
            let wait = Duration::from_secs(3);
            let terminal = control
                .attach_terminal()
                .unwrap()
                .recv_timeout(wait)
                .unwrap()
                .unwrap()
                .terminal;
            for (speaker, label, audience, expected_bank) in [
                ("reed", "yard", LocalAudience::Group, &group),
                ("fern", "yard", LocalAudience::Direct, &dyad),
                ("clover", "loft", LocalAudience::Group, &other),
            ] {
                let turn = control
                    .submit_nonconfidential_turn(
                        terminal,
                        LocalSubmission {
                            speaker: speaker.into(),
                            addressed: Some(entity.as_str().into()),
                            text: "What was reported?".into(),
                            request_id: format!("review-{phase}-{speaker}"),
                        },
                        LocalTopology {
                            audience,
                            conversation: Some(label.into()),
                            reply_to: None,
                        },
                        None,
                    )
                    .unwrap()
                    .recv_timeout(wait)
                    .unwrap()
                    .unwrap();
                assert_eq!(turn.decision.outcome, DecisionOutcome::Respond);
                let memory_grants: Vec<_> = turn
                    .decision
                    .grant_refs
                    .iter()
                    .filter(|grant| grant.starts_with("memory:"))
                    .collect();
                assert_eq!(memory_grants, [&format!("memory:{}:1", expected_bank.bank)]);
                let result = evidence.recv_timeout(wait).unwrap();
                match result {
                    EngineMemoryOutcome::Evidence(items) => {
                        assert!(items.iter().all(|item| item.provenance.scope
                            == expected_bank.bank
                            && !item.text.contains("paraphrase")
                            && item.time.occurred_at_ms.is_none()
                            && item.time.recorded_at_ms.is_some()));
                        let reviews: Vec<_> = items.iter().flat_map(|item| &item.reviews).collect();
                        if expected_bank == &group {
                            if group_max_bytes.is_some() {
                                assert!(items.as_slice() == std::slice::from_ref(&raw_only));
                            }
                            assert_eq!(reviews.len(), usize::from(expected.is_some()));
                            if let Some(status) = expected {
                                let review = reviews[0];
                                assert_eq!(review.belief_id, "yard-seal");
                                assert_eq!(review.status, status);
                                assert_eq!(review.outside_validity_window, phase >= 40);
                                if status == BeliefStatus::Contested {
                                    assert_eq!(review.supporting, [intact.provenance.clone()]);
                                    assert_eq!(review.contradicting, [broken.provenance.clone()]);
                                }
                            }
                            assert!(items.iter().all(|item| !item.text.contains("lilac")));
                        } else if expected_bank == &dyad {
                            assert_eq!(reviews.len(), 1);
                            assert_eq!(reviews[0].belief_id, "private-tag");
                        } else {
                            assert!(reviews.is_empty());
                        }
                    }
                    EngineMemoryOutcome::Empty if expected_bank == &group && !have_rows => {}
                    _ => panic!("expected scoped recall for {}", expected_bank.bank),
                }
                let claim = control
                    .claim_presentation(
                        turn.presentation.unwrap().delivery_id,
                        terminal,
                        turn.local_output.unwrap(),
                    )
                    .unwrap()
                    .recv_timeout(wait)
                    .unwrap()
                    .unwrap();
                let (written, receipt) = claim.render(&mut Vec::new(), |out, text| {
                    std::io::Write::write_all(out, text.as_bytes())
                });
                written.unwrap();
                assert!(
                    control
                        .record_presentation(receipt, Some(terminal.0))
                        .unwrap()
                        .recv_timeout(wait)
                        .unwrap()
                        .unwrap()
                        .is_some()
                );
            }
            control.drain(Instant::now() + wait).unwrap();
            assert!(!runner.join().unwrap().engine_inflight);
            SqliteStore::open(dir.path(), &entity).unwrap()
        };
    store = session(
        store,
        15,
        Some(BeliefStatus::Adopted),
        vec![intact.clone(), private.clone()],
        None,
    );
    store = session(
        store,
        16,
        None,
        vec![intact.clone()],
        Some(raw_only.evidence_bytes()),
    );
    let disputed = store
        .contest_scoped_report(&group, "yard-seal", 1, second, 20)
        .unwrap();
    assert_eq!(disputed.status, BeliefStatus::Contested);
    store = session(store, 25, None, vec![intact.clone()], None);
    store = session(
        store,
        26,
        Some(BeliefStatus::Contested),
        vec![intact.clone(), broken.clone()],
        None,
    );
    let (expected_state, expected_identity) = store.current_revisions().unwrap();
    store
        .revise_belief(BeliefChange {
            binding: &group,
            id: "yard-seal",
            expected_revision: 2,
            expected_state,
            expected_identity,
            attempt: None,
            now_ms: 30,
            max_bytes: 4096,
            update: BeliefUpdate::Adopt {
                proposition: "The later report describes a broken seal.".into(),
                supporting: vec![broken.provenance.clone()],
                validity: BeliefValidity {
                    valid_from_ms: Some(20),
                    valid_to_ms: Some(40),
                },
            },
        })
        .unwrap();
    store = session(
        store,
        40,
        Some(BeliefStatus::Adopted),
        vec![broken.clone()],
        None,
    );
    store
        .commit(&CanonicalCommand::CorrectScopedExperience {
            key: "yard-correction".into(),
            binding: group.clone(),
            source_sequence: second,
            text: "The seal status at the reported time was unknown.".into(),
        })
        .unwrap();
    drop(session(
        store,
        45,
        None,
        vec![intact.clone(), broken.clone()],
        None,
    ));
}

#[test]
fn coordinator_control_fences_a_held_recall_without_waiting_for_the_provider() {
    use aelia_core::tasks::TransitionError;
    use std::sync::mpsc;
    use std::time::Instant;
    let entity = EntityId::new("investigation");
    let dir = support::private_temp();
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let evidence = seed_memory(&mut store);
    let (started, entered) = mpsc::sync_channel(1);
    let (release, held) = mpsc::sync_channel(1);
    let (finished, done) = mpsc::sync_channel(1);
    let provider = ReadFixture::local(move |_: &str, _: MemoryReadBudget, _: Duration| {
        started.send(()).unwrap();
        held.recv_timeout(Duration::from_secs(4)).unwrap();
        finished.send(()).unwrap();
        Ok(evidence.clone())
    });
    let (attempts, claimed) = mpsc::sync_channel(1);
    let (reported, result) = mpsc::sync_channel(1);
    let engine = MediatedEngine(
        move |request: &EngineRequest, sink: &mut dyn CapabilitySink| {
            attempts.send(request.attempt).unwrap();
            let outcome =
                sink.investigate(callback(request.attempt, "call-1"), Duration::from_secs(3));
            reported.send(outcome).unwrap();
            Ok(engine::complete(
                request,
                "stale memory must not be presented",
            ))
        },
    );
    let mut gateway = PerceptionGateway::new(
        Controller::boot(ControllerConfig::new(entity.clone(), 5_000), store, engine).unwrap(),
    );
    gateway
        .register_local_memory_reads(binding(), MemoryReadBudget::RECALL, provider)
        .unwrap();
    let (control, runner) = gateway.start(|| 100, |_, _| {}).unwrap();
    let reply = control
        .submit_local(submission(
            "held-recall",
            Some("investigation"),
            "synthetic request",
        ))
        .unwrap();
    let attempt = claimed.recv_timeout(Duration::from_secs(2)).unwrap();
    entered.recv_timeout(Duration::from_secs(2)).unwrap();
    let limit = Duration::from_millis(500);
    let status = control.status().unwrap().recv_timeout(limit).unwrap();
    assert!(status.engine_inflight);
    let cancel = control
        .cancel_task(attempt.task_id)
        .unwrap()
        .recv_timeout(limit)
        .unwrap()
        .unwrap();
    assert_eq!(cancel, TaskState::Interrupted);
    assert_eq!(
        reply.recv_timeout(limit).unwrap(),
        Err(ControllerError::Task(TransitionError::StaleAttempt))
    );
    assert!(matches!(
        result.recv_timeout(limit).unwrap(),
        EngineMemoryOutcome::StaleAttempt
    ));
    release.send(()).unwrap();
    done.recv_timeout(limit).unwrap();
    control.drain(Instant::now() + limit).unwrap();
    assert!(!runner.join().unwrap().engine_inflight);
    let store = SqliteStore::open(dir.path(), &entity).unwrap();
    assert_eq!(store.engine_usage(attempt).unwrap(), None);
}

fn submission(id: &str, addressed: Option<&str>, text: &str) -> LocalSubmission {
    LocalSubmission {
        speaker: "sam".into(),
        addressed: addressed.map(str::to_owned),
        text: text.into(),
        request_id: id.into(),
    }
}

struct ReadFixture<F>(F, Option<MemoryBinding>);

impl<F> ReadFixture<F> {
    fn local(read: F) -> Self {
        Self(read, None)
    }
}

impl<F> MemoryKernel for ReadFixture<F>
where
    F: FnMut(&str, MemoryReadBudget, Duration) -> Result<Vec<RecalledEvidence>, ProviderError>,
{
    fn recall(
        &mut self,
        _: &MemoryBinding,
        _: &str,
        _: MemoryReadBudget,
    ) -> Result<Vec<RecalledEvidence>, ProviderError> {
        panic!("investigation must pass a timeout to each read")
    }

    fn recall_bounded(
        &mut self,
        binding: &MemoryBinding,
        query: &str,
        budget: MemoryReadBudget,
        timeout: Duration,
    ) -> Result<Vec<RecalledEvidence>, ProviderError> {
        match &self.1 {
            Some(expected) => assert_eq!(binding, expected),
            None => assert_eq!(*binding, self::binding()),
        }
        (self.0)(query, budget, timeout)
    }

    fn reflect(
        &mut self,
        _: &MemoryBinding,
        _: &str,
        _: MemoryReadBudget,
    ) -> Result<ReflectionProposal, ProviderError> {
        panic!("read-only investigation must not reflect")
    }
}

fn seed_memory(store: &mut SqliteStore) -> Vec<RecalledEvidence> {
    let binding = binding();
    store.bind_memory(&binding).unwrap();
    let mut evidence = Vec::new();
    for (key, text) in [
        ("rafa", "Rafa reported intact"),
        ("lei", "Lei reported broken"),
    ] {
        store
            .commit(&CanonicalCommand::Experience {
                key: key.into(),
                source: "fixture".into(),
                text: text.into(),
                retention: Retention::IndexEligible,
            })
            .unwrap();
        let job = store.claim_memory_job(&binding, 1, 100).unwrap().unwrap();
        let source = job.provenance().clone();
        store
            .finish_memory_job(
                job,
                MemoryJobResult::Retain {
                    operation_ref: format!("{key}-operation"),
                    status: MemoryOperationStatus::Completed,
                },
                2,
            )
            .unwrap();
        evidence.push(RecalledEvidence {
            bank_id: binding.bank.clone(),
            text: text.into(),
            provenance: source,
            provider_id: None,
        });
    }
    evidence
}

fn running_investigation(
    granted: bool,
) -> (
    Controller<DisabledEngine>,
    AttemptRef,
    Vec<RecalledEvidence>,
) {
    let entity = EntityId::new("investigation");
    let mut store = SqliteStore::in_memory(&entity).unwrap();
    let evidence = seed_memory(&mut store);
    let mut decision = ParticipationDecision::new(
        DecisionOutcome::Respond,
        DecisionReason::AddressedRequest,
        Some(ActorId::new("speaker")),
        Audience::Group,
        true,
        None,
    );
    let snapshot = store.state_snapshot().unwrap();
    decision.decision_id = "investigation-task".into();
    decision.state_revision = snapshot.state().revision;
    decision.identity_revision = store.identity_projection().unwrap().revision;
    decision.context_ref = Some("investigation-context".into());
    if granted {
        decision.grant_refs.push("memory:room:1".into());
    }
    store
        .commit_participation(ParticipationCommit {
            decision: &decision,
            proposal: None,
            snapshot: &snapshot,
            cognition: &CognitionConfig::default(),
            now_ms: 99,
            source_key: None,
            message: None,
            policy_revision: None,
            closes_defer: None,
            reviewed_goal: None,
            task_deadline: None,
            task_budget: None,
            checkpoint: None,
        })
        .unwrap();
    let mut controller = Controller::boot_at(
        ControllerConfig::new(entity, 1_000),
        store,
        DisabledEngine,
        100,
    )
    .unwrap();
    let TaskOutcome::Admitted(task) = controller
        .local_task_command(TaskCommand::AdmitBounded {
            decision: decision.decision_id,
            deadline: 150,
            now: 100,
            budget: ExecutionBudget {
                max_output_tokens: 0,
                max_wall_ms: 50,
                requires_engine: false,
            },
        })
        .unwrap()
    else {
        panic!("task was not admitted")
    };
    let TaskOutcome::Claimed(attempt) = controller
        .local_task_command(TaskCommand::Claim { task, now: 100 })
        .unwrap()
    else {
        panic!("task was not claimed")
    };
    (controller, attempt, evidence)
}
