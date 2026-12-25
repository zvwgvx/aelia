mod support;

use aelia_core::cognition::{CognitiveDynamics, ObservationInput};
use aelia_core::executive::scheduler::CognitiveScheduler;
use aelia_core::executive::{CognitiveView, Executive, Observation};
use aelia_core::state::kernel::{StateKernel, StateKernelError, StateStore};
use aelia_domain::{
    ActorId, AffectState, Audience, CanonicalCommand, CognitionConfig, CognitiveState,
    DecisionOutcome, EntityId, Interest, ProposalOrigin, SchedulerState, SocialContext,
    StateProposal,
};
use aelia_infra::storage::SqliteStore;

const ENTITY: &str = "aelia";

fn config() -> CognitionConfig {
    CognitionConfig::new(
        vec![
            Interest::new("rust", &["rust", "cargo"]),
            Interest::new("music", &["music", "piano"]),
        ],
        0.25,
    )
    .with_affect_half_life_ms(100)
}

fn scheduler_config() -> CognitionConfig {
    let mut cfg = config();
    cfg.scheduler_cooldown_ms = 60_000;
    cfg.scheduler_quota = 3;
    cfg
}

fn state_with(focus: Option<&str>, salience: &[(&str, f32)]) -> CognitiveState {
    let mut state = CognitiveState::default();
    state.attention.focus_topic = focus.map(str::to_owned);
    for (topic, value) in salience {
        state.attention.salience.insert((*topic).to_owned(), *value);
    }
    state
}

fn evaluate(
    text: &str,
    addressed_entity: Option<&str>,
    state: &CognitiveState,
    config: &CognitionConfig,
) -> aelia_domain::ParticipationDecision {
    let entity = EntityId::new(ENTITY);
    let social = SocialContext {
        speaker: Some(ActorId::new("eva")),
        addressed_entity: addressed_entity.map(EntityId::new),
        audience: Audience::Group,
        message: None,
    };
    Executive.evaluate(
        &Observation {
            social: &social,
            text,
            decision_id: "decision-1".into(),
            trigger_refs: vec!["turn-1".into()],
            evidence_refs: vec!["turn-1".into()],
            context_ref: None,
        },
        &CognitiveView {
            entity: &entity,
            now: 10,
            quiet_until: None,
            state,
            identity_revision: 1,
            config,
            grant_refs: &[],
        },
    )
}

#[test]
fn addressed_interest_topic_raises_salience_and_can_shift_focus() {
    let dynamics = CognitiveDynamics::new(config());
    let current = CognitiveState::default();
    let input = ObservationInput::new("tell me about rust and cargo", true, false)
        .with_evidence(vec!["turn-1".into()]);
    let proposal = dynamics.observe(&current, &input, 10);

    assert_eq!(proposal.origin, ProposalOrigin::Observe);
    assert_eq!(proposal.expected_revision, current.revision);
    assert_eq!(proposal.evidence_refs, vec!["turn-1".to_owned()]);
    assert!(proposal.after.attention.salience_of("rust") > 0.0);
    assert_eq!(
        proposal.after.attention.focus_topic.as_deref(),
        Some("rust")
    );
    assert_eq!(proposal.after.revision, current.revision);

    // The executive reads the same deterministic match from the view.
    let decision = evaluate(
        "tell me about rust and cargo",
        Some(ENTITY),
        &proposal.after,
        &config(),
    );
    assert_eq!(decision.outcome, DecisionOutcome::Respond);
    assert!(
        decision
            .rationale_factors
            .iter()
            .any(|factor| factor.as_str() == "interest:rust")
    );
    assert_eq!(decision.state_revision, current.revision);
    assert_eq!(decision.identity_revision, 1);
    assert_eq!(decision.trigger_refs, vec!["turn-1".to_owned()]);
    assert!(decision.grant_refs.is_empty());
}

#[test]
fn overheard_topic_raises_salience_weakly_without_capturing_focus() {
    let dynamics = CognitiveDynamics::new(config());
    let current = state_with(Some("rust"), &[("rust", 0.9)]);
    let input = ObservationInput::new("she plays piano and music", false, false);
    let proposal = dynamics.observe(&current, &input, 10);

    let music = proposal.after.attention.salience_of("music");
    assert!(music > 0.0, "overheard interest still registers weakly");
    assert!(
        music < proposal.after.attention.salience_of("rust"),
        "overheard raise is weaker than addressed focus salience"
    );
    assert_eq!(
        proposal.after.attention.focus_topic.as_deref(),
        Some("rust"),
        "weak overheard salience must not capture focus"
    );
}

#[test]
fn own_output_never_raises_salience_or_forms_intention() {
    let dynamics = CognitiveDynamics::new(config());
    let current = CognitiveState::default();
    let input = ObservationInput::new("rust rust rust", true, true);
    let proposal = dynamics.observe(&current, &input, 10);
    assert_eq!(proposal.after.attention.salience_of("rust"), 0.0);
    assert_eq!(proposal.after.attention.focus_topic, None);

    // No grant is consulted: the scheduler signature has no grant input, and
    // own output is rejected on origin alone.
    let scheduler = CognitiveScheduler::new(scheduler_config());
    assert!(scheduler.form_intention(&current, &input, 10).is_none());
}

#[test]
fn addressed_interest_forms_intention_without_grants_and_respects_cooldown() {
    let scheduler = CognitiveScheduler::new(scheduler_config());
    let current = CognitiveState::default();
    let input =
        ObservationInput::new("rust please", true, false).with_evidence(vec!["turn-7".into()]);
    let (candidate, proposal) = scheduler
        .form_intention(&current, &input, 10)
        .expect("addressed interest forms an intention");
    assert_eq!(candidate.reason, "interest:rust");
    assert_eq!(candidate.evidence_refs, vec!["turn-7".to_owned()]);
    // TTL is the declared config intention_ttl_ms (default 30_000 ms);
    // cooldown_until is now + scheduler cooldown (60_000 ms). The
    // adoption proposal carries the candidate's expiry.
    assert_eq!(candidate.expires_at, 30_010);
    assert_eq!(candidate.cooldown_until, 60_010);
    assert_eq!(proposal.expires_at, Some(candidate.expires_at));
    // depth is the chain depth before this formation (0 = first).
    assert_eq!(candidate.depth, 0);
    assert_eq!(candidate.goal_ref, None);
    assert_eq!(proposal.after.scheduler.quota_remaining, 2);
    assert_eq!(proposal.after.scheduler.depth, 1);
    assert_eq!(proposal.after.scheduler.last_formed_at, Some(10));

    // Inside the cooldown (60_000 ms) the adopted scheduler state
    // blocks a second one; at the boundary it forms again.
    let input2 = ObservationInput::new("more rust", true, false);
    assert!(
        scheduler
            .form_intention(&proposal.after, &input2, 30_010)
            .is_none()
    );
    assert!(
        scheduler
            .form_intention(&proposal.after, &input2, 60_010)
            .is_some()
    );
}

#[test]
fn affect_is_clamped_and_decays_without_revising_identity() {
    assert_eq!(AffectState::new(5.0, -3.0), AffectState::new(1.0, -1.0));
    assert_eq!(
        AffectState {
            valence: 5.0,
            arousal: -3.0
        }
        .clamped(),
        AffectState::new(1.0, -1.0)
    );
    assert_eq!(AffectState::new(f32::NAN, 0.5).valence, 0.0);

    let dynamics = CognitiveDynamics::new(config());
    let current = CognitiveState {
        affect: AffectState::new(0.8, 0.4),
        ..CognitiveState::default()
    };
    let decayed = dynamics.decay(&current, 100);
    assert_eq!(decayed.origin, ProposalOrigin::Decay);
    assert!(
        (decayed.after.affect.valence - 0.4).abs() < 0.01,
        "one half-life halves valence, got {}",
        decayed.after.affect.valence
    );
    let settled = dynamics.decay(&current, 100_000);
    assert_eq!(settled.after.affect, AffectState::default());

    // Adopting an affect-only proposal never touches identity revision.
    // Seed the stored snapshot through a valid Intention proposal first,
    // then decay from that adopted snapshot (kernel rightly rejects a
    // Decay proposal computed against a different snapshot).
    let dir = support::private_temp();
    let entity = EntityId::new(ENTITY);
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    {
        let mut kernel = StateKernel::new(&mut store, CognitionConfig::default());
        let mut seed_after = kernel.current_state().unwrap();
        seed_after.affect = current.affect;
        seed_after.affect_updated_at = 0;
        seed_after.updated_at = 0;
        seed_after.scheduler = valid_proposal(0, 0).after.scheduler;
        let mut seed = StateProposal::new(
            ProposalOrigin::Intention,
            0,
            vec!["seed".into()],
            0,
            seed_after,
        );
        seed.expires_at = Some(30_000);
        kernel.apply(seed, 0).unwrap();
        let adopted = kernel.current_state().unwrap();
        let proposal = dynamics.decay(&adopted, 100);
        assert_eq!(proposal.origin, ProposalOrigin::Decay);
        let outcome = kernel.apply(proposal, 100).unwrap();
        assert_eq!(outcome.revision, 2);
    }
    assert_eq!(store.identity().unwrap().revision(), 1);
    // One revision space: adoption advances canonical_head.state_revision
    // together with the cognitive revision (freeze audit). The old
    // assertion (`state_revision == 0`) encoded parallel revision spaces.
    assert_eq!(store.head().unwrap().state_revision, 2);
}

#[test]
fn addressed_input_admits_reasoning_without_an_interest_match_or_attention_change() {
    let current = CognitiveState::default();
    let dynamics = CognitiveDynamics::new(config());
    let input = ObservationInput::new("gardening tips please", true, false);
    let proposal = dynamics.observe(&current, &input, 10);
    assert_eq!(
        proposal.after.attention, current.attention,
        "no interest match means no attention change"
    );

    let decision = evaluate("gardening tips please", Some(ENTITY), &current, &config());
    assert_eq!(decision.outcome, DecisionOutcome::Respond);
    assert_eq!(decision.state_revision, current.revision);
    assert!(decision.needs_reasoning);
}

#[test]
fn stale_state_proposal_is_rejected_without_partial_mutation() {
    let dir = support::private_temp();
    let entity = EntityId::new(ENTITY);
    let dynamics = CognitiveDynamics::new(config());
    let mut store = SqliteStore::open(dir.path(), &entity).unwrap();
    let mut kernel = StateKernel::new(&mut store, CognitionConfig::default());
    assert_eq!(kernel.current_state().unwrap(), CognitiveState::default());

    let input = ObservationInput::new("rust please", true, false);
    let proposal = dynamics.observe(&kernel.current_state().unwrap(), &input, 10);
    let outcome = kernel.apply(proposal, 10).unwrap();
    assert_eq!(outcome.revision, 1);
    assert!(outcome.sequence > 0);
    let adopted = kernel.current_state().unwrap();
    assert_eq!(adopted.revision, 1);
    assert_eq!(adopted.attention.focus_topic.as_deref(), Some("rust"));

    // A proposal built against the pre-adoption revision is stale now.
    let stale_after = CognitiveState {
        attention: aelia_domain::AttentionState::default().with_salience("music", 0.9),
        ..CognitiveState::default()
    };
    let stale = StateProposal {
        origin: ProposalOrigin::Observe,
        scope: "local".into(),
        expected_revision: 0,
        evidence_refs: vec!["turn-2".into()],
        expires_at: None,
        at: 11,
        after: stale_after,
        semantic_topic: None,
        affect_signal: None,
        attention_scope: aelia_domain::AttentionScope::OwnerLocal,
    };
    assert_eq!(
        kernel.apply(stale, 11),
        Err(StateKernelError::StaleRevision { actual: 1 })
    );
    assert_eq!(kernel.current_state().unwrap(), adopted);
    drop(kernel);
    assert_eq!(
        store.head().unwrap().sequence,
        1,
        "stale proposal must not append a journal event (only the adoption)"
    );
    drop(store);

    // Adopted snapshot survives reopen; identity revision never moved.
    let mut reopened = SqliteStore::open(dir.path(), &entity).unwrap();
    {
        let kernel = StateKernel::new(&mut reopened, CognitionConfig::default());
        assert_eq!(kernel.current_state().unwrap(), adopted);
    }
    assert_eq!(reopened.identity().unwrap().revision(), 1);
}

#[test]
fn semantic_affect_is_rederived_and_can_compose_with_attention() {
    use aelia_domain::{
        AffectActivation, AffectSignal, AffectValence, SemanticTopic, TopicPriority,
    };

    let mut store = SqliteStore::in_memory(&EntityId::new(ENTITY)).unwrap();
    let config = CognitionConfig::default();
    let dynamics = CognitiveDynamics::new(config.clone());
    let mut kernel = StateKernel::new(&mut store, config);
    let current = kernel.current_state().unwrap();
    let neutral = AffectSignal {
        valence: AffectValence::Neutral,
        activation: AffectActivation::Neutral,
        strength_percent: 100,
    };
    assert!(
        dynamics
            .apply_semantic_affect(&current, None, neutral, "turn".into(), 1)
            .is_none()
    );
    let signal = AffectSignal {
        valence: AffectValence::Negative,
        activation: AffectActivation::Activating,
        strength_percent: 50,
    };
    assert!(
        dynamics
            .apply_semantic_affect(
                &current,
                None,
                AffectSignal {
                    strength_percent: 101,
                    ..signal
                },
                "turn".into(),
                1
            )
            .is_none()
    );
    let topic = SemanticTopic {
        label: "mapmaking".into(),
        priority: TopicPriority::Substantive,
        addressed: true,
    };
    let proposal = dynamics
        .apply_semantic_affect(&current, Some(&topic), signal, "turn".into(), 1)
        .unwrap();
    let mut forged = proposal.clone();
    forged.after.affect.valence = 0.5;
    assert_eq!(
        kernel.apply(forged, 1),
        Err(StateKernelError::InvalidProposal)
    );
    let mut forged = proposal.clone();
    forged.semantic_topic.as_mut().unwrap().label = "weather".into();
    assert_eq!(
        kernel.apply(forged, 1),
        Err(StateKernelError::InvalidProposal)
    );
    let mut forged = proposal.clone();
    forged.semantic_topic.as_mut().unwrap().addressed = false;
    assert_eq!(
        kernel.apply(forged, 1),
        Err(StateKernelError::InvalidProposal)
    );
    assert_eq!(kernel.current_state().unwrap(), current);
    assert_eq!(
        kernel.apply(proposal, 1).unwrap().revision,
        current.revision + 1
    );
    let adopted = kernel.current_state().unwrap();
    assert!((adopted.affect.valence + 0.04).abs() < 1e-6);
    assert!((adopted.affect.arousal - 0.03).abs() < 1e-6);
    assert_eq!(adopted.attention.focus_topic.as_deref(), Some("mapmaking"));
    assert_eq!(kernel.identity_revision().unwrap(), 1);
}

fn valid_proposal(expected: u64, at: u64) -> StateProposal {
    let mut after = CognitiveState {
        affect: AffectState {
            valence: 0.25,
            arousal: -0.5,
        },
        scheduler: SchedulerState {
            last_formed_at: Some(at),
            quota_remaining: 3,
            depth: 1,
            window_started_at: Some(at),
        },
        ..CognitiveState::default()
    };
    after.attention.set_salience("rust", 0.5);
    after.attention.focus_topic = Some("rust".into());
    after.updated_at = at;
    let mut proposal = StateProposal::new(
        ProposalOrigin::Intention,
        expected,
        vec!["turn-1".into()],
        at,
        after,
    );
    proposal.expires_at = Some(at + CognitionConfig::default().intention_ttl_ms);
    proposal
}

fn open_store(dir: &tempfile::TempDir) -> SqliteStore {
    SqliteStore::open(dir.path(), &EntityId::new(ENTITY)).unwrap()
}

fn inspect_db(dir: &tempfile::TempDir) -> rusqlite::Connection {
    rusqlite::Connection::open(dir.path().join("canonical.sqlite3")).unwrap()
}

fn corrupt_state<F: FnOnce(&rusqlite::Connection)>(
    dir: &tempfile::TempDir,
    corrupt: F,
    break_payload: bool,
) {
    let inspector = inspect_db(dir);
    corrupt(&inspector);
    if break_payload {
        // The payload column CHECKs json_valid, so corrupting bytes via
        // SQL is impossible; replace the payload with valid JSON that is
        // still structurally incomplete (missing attention/affect/etc.).
        inspector
            .execute(
                "UPDATE cognitive_state SET payload='{}' WHERE singleton=1",
                [],
            )
            .unwrap();
    }
}

#[test]
fn adoption_keeps_canonical_and_cognitive_revisions_in_lockstep() {
    let dir = support::private_temp();
    let mut store = open_store(&dir);
    assert_eq!(store.head().unwrap().state_revision, 0);

    let outcome = {
        let mut kernel = StateKernel::new(&mut store, CognitionConfig::default());
        assert_eq!(kernel.current_state().unwrap().revision, 0);
        kernel.apply(valid_proposal(0, 10), 10).unwrap()
    };
    assert_eq!(outcome.revision, 1);
    let head = store.head().unwrap();
    assert_eq!(
        head.state_revision, 1,
        "canonical_head.state_revision must equal the cognitive revision"
    );

    let inspector = inspect_db(&dir);
    let row: (i64, Option<i64>, i64) = inspector
        .query_row(
            "SELECT state_revision, base_state_revision, identity_revision \
             FROM events WHERE sequence = ?1",
            [i64::try_from(outcome.sequence).unwrap()],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        row,
        (1, Some(0), 1),
        "journal row must carry resulting revision 1 and base 0"
    );
    let cognitive_revision: i64 = inspector
        .query_row(
            "SELECT revision FROM cognitive_state WHERE singleton = 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(cognitive_revision, 1);
    drop(inspector);
    drop(store);

    let reopened = open_store(&dir);
    assert_eq!(reopened.head().unwrap().state_revision, 1);
    assert_eq!(
        StateKernel::new(&mut { reopened }, CognitionConfig::default())
            .current_state()
            .unwrap()
            .revision,
        1
    );
}

#[test]
fn adoption_journals_every_evidence_reference_with_revisions() {
    let dir = support::private_temp();
    let mut store = open_store(&dir);
    let mut proposal = valid_proposal(0, 10);
    proposal.evidence_refs = vec![
        "turn:alpha".into(),
        "goal:beta".into(),
        "memory:gamma".into(),
    ];
    let outcome = StateKernel::new(&mut store, CognitionConfig::default())
        .apply(proposal.clone(), 11)
        .unwrap();
    drop(store);
    let conn = inspect_db(&dir);
    let row: (i64, i64, i64, String, i64, i64, i64) = conn.query_row(
        "SELECT base_state_revision, state_revision, identity_revision, evidence_refs_json, occurred_at, observed_at, ingested_at_ms FROM events WHERE sequence=?1",
        [i64::try_from(outcome.sequence).unwrap()],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?)),
    ).unwrap();
    assert_eq!(
        (row.0, row.1, row.2, row.4, row.5, row.6),
        (0, 1, 1, 10, 10, 11)
    );
    assert_eq!(
        serde_json::from_str::<Vec<String>>(&row.3).unwrap(),
        proposal.evidence_refs
    );
    assert_eq!(
        open_store(&dir).head().unwrap().state_revision,
        outcome.revision
    );
}

#[test]
fn interleaved_set_state_after_adoption_shares_one_revision_space() {
    let dir = support::private_temp();
    let mut store = open_store(&dir);

    {
        let mut kernel = StateKernel::new(&mut store, CognitionConfig::default());
        kernel.apply(valid_proposal(0, 10), 10).unwrap();
    }
    assert_eq!(store.head().unwrap().state_revision, 1);

    // The legacy writer continues in the SAME revision space (expected 1
    // succeeds, lands on 2); the cognitive row must follow, not fork.
    let outcome = store
        .commit(&CanonicalCommand::SetState {
            key: "legacy-1".into(),
            expected_revision: 1,
            value: 42,
        })
        .unwrap();
    assert_eq!(outcome.state_revision, 2);
    assert_eq!(store.head().unwrap().state_revision, 2);

    let inspector = inspect_db(&dir);
    let (cognitive_revision, payload): (i64, String) = inspector
        .query_row(
            "SELECT revision, payload FROM cognitive_state WHERE singleton = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(
        cognitive_revision, 2,
        "legacy SetState must advance the cognitive row too (no parallel spaces)"
    );
    let payload_value: serde_json::Value = serde_json::from_str(&payload).unwrap();
    assert_eq!(payload_value["state_value"], 42);
    drop(inspector);

    // A cognitive proposal against the now-current revision adopts at 3.
    {
        let mut kernel = StateKernel::new(&mut store, CognitionConfig::default());
        assert_eq!(kernel.current_state().unwrap().revision, 2);
        let now = 60_010;
        let outcome = kernel.apply(valid_proposal(2, now), now).unwrap();
        assert_eq!(outcome.revision, 3);
    }
    assert_eq!(store.head().unwrap().state_revision, 3);
}

#[test]
fn missing_cognitive_row_surfaces_unavailable_never_a_healthy_default() {
    let dir = support::private_temp();
    drop(open_store(&dir));

    corrupt_state(
        &dir,
        |inspector| {
            inspector
                .execute("DELETE FROM cognitive_state WHERE singleton = 1", [])
                .unwrap();
        },
        false,
    );

    // The open-time revision cross-check refuses a store whose cognitive
    // row is gone (CommitError::Unavailable), and kernel reads over a
    // live handle likewise surface Unavailable rather than a default.
    assert_eq!(
        SqliteStore::open(dir.path(), &EntityId::new(ENTITY)).map(|_| ()),
        Err(aelia_domain::CommitError::Unavailable)
    );
}

#[test]
fn corrupt_cognitive_payload_surfaces_unavailable_never_a_healthy_default() {
    let dir = support::private_temp();
    drop(open_store(&dir));

    corrupt_state(&dir, |_| {}, true);

    let mut store = open_store(&dir);
    let mut kernel = StateKernel::new(&mut store, CognitionConfig::default());
    assert_eq!(
        kernel.current_state(),
        Err(StateKernelError::Unavailable),
        "corrupt cognitive payload must surface Unavailable"
    );
    assert_eq!(
        kernel.apply(valid_proposal(0, 10), 10),
        Err(StateKernelError::Unavailable)
    );
}

#[test]
fn expiry_is_judged_against_the_commit_clock_not_the_proposal_time() {
    let dir = support::private_temp();
    let mut store = open_store(&dir);
    let mut kernel = StateKernel::new(&mut store, CognitionConfig::default());

    // Proposal created at t=10 with expiry 20: adopting at t=15 is fresh
    // even though the proposal's own clock (10) is before expiry only by
    // construction; the decisive comparison is commit_now vs expires_at.
    let mut proposal = valid_proposal(0, 10);
    proposal.expires_at = Some(20);
    assert_eq!(kernel.apply(proposal, 20), Err(StateKernelError::Expired));
    assert_eq!(kernel.current_state().unwrap().revision, 0);

    // Same proposal shape committed before expiry (commit clock 19 < 20)
    // is adopted even though proposal.at (10) says nothing about it.
    let mut fresh = valid_proposal(0, 10);
    fresh.expires_at = Some(20);
    let outcome = kernel.apply(fresh, 19).unwrap();
    assert_eq!(outcome.revision, 1);
    assert_eq!(kernel.current_state().unwrap().revision, 1);
}

#[test]
fn adoption_rejects_out_of_range_affect_and_salience_instead_of_clamping() {
    let dir = support::private_temp();
    let mut store = open_store(&dir);
    let mut kernel = StateKernel::new(&mut store, CognitionConfig::default());

    // Affect beyond [-1, 1] (hand-built, bypassing AffectState::new).
    let mut bad_affect = valid_proposal(0, 10);
    bad_affect.after.affect = AffectState {
        valence: 1.5,
        arousal: 0.0,
    };
    assert_eq!(
        kernel.apply(bad_affect, 10),
        Err(StateKernelError::InvalidProposal)
    );

    // Non-finite affect.
    let mut nan_affect = valid_proposal(0, 10);
    nan_affect.after.affect = AffectState {
        valence: f32::NAN,
        arousal: 0.0,
    };
    assert_eq!(
        kernel.apply(nan_affect, 10),
        Err(StateKernelError::InvalidProposal)
    );

    // Salience beyond [0, 1].
    let mut bad_salience = valid_proposal(0, 10);
    bad_salience
        .after
        .attention
        .salience
        .insert("rust".into(), 1.5);
    assert_eq!(
        kernel.apply(bad_salience, 10),
        Err(StateKernelError::InvalidProposal)
    );

    // Negative salience.
    let mut negative_salience = valid_proposal(0, 10);
    negative_salience
        .after
        .attention
        .salience
        .insert("rust".into(), -0.25);
    assert_eq!(
        kernel.apply(negative_salience, 10),
        Err(StateKernelError::InvalidProposal)
    );

    assert_eq!(
        kernel.current_state().unwrap(),
        CognitiveState::default(),
        "rejected proposals must not mutate adopted state"
    );
}

#[test]
fn adoption_rejects_focus_topic_without_positive_salience() {
    let dir = support::private_temp();
    let mut store = open_store(&dir);
    let mut kernel = StateKernel::new(&mut store, CognitionConfig::default());

    // Focus on a topic with no salience entry (salience 0).
    let mut untracked = valid_proposal(0, 10);
    untracked.after.attention.focus_topic = Some("music".into());
    assert_eq!(
        kernel.apply(untracked, 10),
        Err(StateKernelError::InvalidProposal)
    );

    // Focus on a topic whose salience is exactly 0.
    let mut zeroed = valid_proposal(0, 10);
    zeroed.after.attention.salience.insert("rust".into(), 0.0);
    assert_eq!(
        kernel.apply(zeroed, 10),
        Err(StateKernelError::InvalidProposal)
    );

    // Blank focus topic.
    let mut blank = valid_proposal(0, 10);
    blank.after.attention.focus_topic = Some("  ".into());
    assert_eq!(
        kernel.apply(blank, 10),
        Err(StateKernelError::InvalidProposal)
    );

    assert_eq!(kernel.current_state().unwrap().revision, 0);
}

#[test]
fn adoption_rejects_non_monotonic_updated_at() {
    let dir = support::private_temp();
    let mut store = open_store(&dir);
    let mut kernel = StateKernel::new(&mut store, CognitionConfig::default());

    // First adoption lands at updated_at = 10.
    kernel.apply(valid_proposal(0, 10), 10).unwrap();

    // A proposal whose snapshot predates the adopted updated_at is
    // rejected, not silently adopted with a backwards clock.
    let mut stale_clock = valid_proposal(1, 5);
    stale_clock.after.updated_at = 5;
    assert_eq!(
        kernel.apply(stale_clock, 12),
        Err(StateKernelError::InvalidProposal)
    );

    // updated_at before the proposal's own time is non-monotonic too
    // (snapshot claims to predate the decision that produced it).
    let mut predated = valid_proposal(1, 20);
    predated.after.updated_at = 15;
    assert_eq!(
        kernel.apply(predated, 20),
        Err(StateKernelError::InvalidProposal)
    );

    assert_eq!(kernel.current_state().unwrap().updated_at, 10);
}

#[test]
fn configured_scheduler_policy_is_shared_with_kernel() {
    let dir = support::private_temp();
    let mut store = open_store(&dir);
    let mut cfg = config();
    cfg.scheduler_quota = 12;
    cfg.scheduler_max_depth = 10;
    cfg.scheduler_cooldown_ms = 5;
    cfg.quota_window_ms = 1_000;
    cfg.intention_ttl_ms = 7;
    let scheduler = CognitiveScheduler::new(cfg.clone());
    let mut kernel = StateKernel::new(&mut store, cfg);
    let input = ObservationInput::new("rust", true, false).with_evidence(vec!["turn-1".into()]);
    for step in 0..10 {
        let now = 10 + step * 5;
        let current = kernel.current_state().unwrap();
        let (candidate, proposal) = scheduler.form_intention(&current, &input, now).unwrap();
        assert_eq!(candidate.expires_at, now + 7);
        assert_eq!(candidate.cooldown_until, now + 5);
        assert_eq!(proposal.expires_at, Some(now + 7));
        kernel.apply(proposal, now).unwrap();
        assert!(
            scheduler
                .form_intention(&kernel.current_state().unwrap(), &input, now + 4)
                .is_none()
        );
    }
    let current = kernel.current_state().unwrap();
    assert_eq!(current.scheduler.depth, 10);
    assert_eq!(current.scheduler.quota_remaining, 2);
    assert!(scheduler.form_intention(&current, &input, 60).is_none());
    let (_, refilled) = scheduler.form_intention(&current, &input, 1_010).unwrap();
    kernel.apply(refilled, 1_010).unwrap();
    assert_eq!(
        kernel.current_state().unwrap().scheduler.quota_remaining,
        11
    );
}

#[test]
fn configured_kernel_bounds_reject_default_compatible_escapes() {
    let dir = support::private_temp();
    let mut store = open_store(&dir);
    let mut cfg = config();
    cfg.scheduler_quota = 2;
    cfg.scheduler_max_depth = 1;
    let mut kernel = StateKernel::new(&mut store, cfg);
    let mut quota = valid_proposal(0, 10);
    quota.after.scheduler.quota_remaining = 3;
    assert_eq!(
        kernel.apply(quota, 10),
        Err(StateKernelError::InvalidProposal)
    );
    let mut depth = valid_proposal(0, 10);
    depth.after.scheduler.quota_remaining = 1;
    depth.after.scheduler.depth = 2;
    assert_eq!(
        kernel.apply(depth, 10),
        Err(StateKernelError::InvalidProposal)
    );
}

#[test]
fn adoption_rejects_scheduler_quota_and_depth_escapes() {
    let dir = support::private_temp();
    let mut store = open_store(&dir);
    let mut kernel = StateKernel::new(&mut store, CognitionConfig::default());

    // Quota granted out of thin air: exceeds the declared bound.
    let mut quota_escape = valid_proposal(0, 10);
    quota_escape.after.scheduler.quota_remaining = 99;
    assert_eq!(
        kernel.apply(quota_escape, 10),
        Err(StateKernelError::InvalidProposal)
    );

    // Depth beyond the declared cap (even from cold state).
    let mut over_cap = valid_proposal(0, 10);
    over_cap.after.scheduler = SchedulerState {
        last_formed_at: Some(10),
        quota_remaining: 0,
        depth: 9,
        window_started_at: Some(10),
    };
    assert_eq!(
        kernel.apply(over_cap, 10),
        Err(StateKernelError::InvalidProposal)
    );

    assert_eq!(kernel.current_state().unwrap().revision, 0);

    // With a live window open, depth may advance one step per adoption
    // but never leap, and quota may never be granted back into the same
    // window.
    kernel.apply(valid_proposal(0, 10), 10).unwrap();
    let mut depth_jump = valid_proposal(1, 20);
    depth_jump.after.scheduler = SchedulerState {
        last_formed_at: Some(20),
        quota_remaining: 2,
        depth: 5,
        window_started_at: Some(10),
    };
    assert_eq!(
        kernel.apply(depth_jump, 20),
        Err(StateKernelError::InvalidProposal)
    );
    let mut quota_topup = valid_proposal(1, 20);
    quota_topup.after.scheduler = SchedulerState {
        last_formed_at: Some(20),
        quota_remaining: 4,
        depth: 2,
        window_started_at: Some(10),
    };
    assert_eq!(
        kernel.apply(quota_topup, 20),
        Err(StateKernelError::InvalidProposal)
    );

    assert_eq!(kernel.current_state().unwrap().revision, 1);
}

#[test]
fn scoped_attention_can_only_be_adopted_with_its_ingress_and_decay_cannot_move_it() {
    use aelia_domain::{
        AttentionScope, CommitError, ConversationScope, DecisionReason, ParticipationDecision,
    };
    use aelia_infra::storage::{ParticipationCommit, ParticipationError};

    let entity = EntityId::new(ENTITY);
    let mut store = SqliteStore::in_memory(&entity).unwrap();
    let cfg = config();
    let dynamics = CognitiveDynamics::new(cfg.clone());
    let audience = Audience::Participant(ActorId::new("fern"));
    let direct = ConversationScope::local_chat("shared-label", &audience).unwrap();
    let group = ConversationScope::local_chat("shared-label", &Audience::Group).unwrap();
    let scope = AttentionScope::Conversation(direct.clone());
    let snapshot = store.state_snapshot().unwrap();
    let input = ObservationInput::new("piano music", true, false)
        .with_attention_scope(scope.clone())
        .with_evidence(vec!["fixture-ingress".into()]);
    let proposal = dynamics.observe(snapshot.state(), &input, 10);
    let before = store.head().unwrap();
    assert_eq!(
        StateKernel::new(&mut store, cfg.clone()).apply(proposal.clone(), 10),
        Err(StateKernelError::InvalidProposal)
    );
    let commit = |store: &mut SqliteStore, audience, scope: &ConversationScope| {
        let mut decision = ParticipationDecision::new(
            DecisionOutcome::Observe,
            DecisionReason::NotAddressed,
            None,
            audience,
            false,
            None,
        );
        decision.decision_id = "scoped-attention".into();
        decision.state_revision = 1;
        decision.identity_revision = 1;
        store.commit_turn(
            ParticipationCommit {
                decision: &decision,
                proposal: Some(&proposal),
                snapshot: &snapshot,
                cognition: &cfg,
                now_ms: 10,
                source_key: Some("local:fixture-ingress"),
                message: None,
                policy_revision: None,
                closes_defer: None,
                reviewed_goal: None,
                task_deadline: None,
                task_budget: None,
                checkpoint: None,
            },
            None,
            Some(scope),
            None,
        )
    };
    assert_eq!(
        commit(&mut store, Audience::Group, &group),
        Err(ParticipationError::Store(CommitError::InvalidInput))
    );
    assert_eq!(store.head().unwrap(), before);
    commit(&mut store, audience, &direct).unwrap();
    let current = store.current_state().unwrap();
    assert_eq!(current.revision, 1);
    assert_eq!(
        current.attention_for(&scope).unwrap().salience_of("music"),
        1.0
    );
    assert!(
        current
            .attention_for(&AttentionScope::Conversation(group.clone()))
            .is_none()
    );

    let mut moved = dynamics.decay(&current, 60_010);
    moved.after.conversation_attention[0].scope = group;
    let mut kernel = StateKernel::new(&mut store, cfg);
    assert_eq!(
        kernel.apply(moved, 60_010),
        Err(StateKernelError::InvalidProposal)
    );
    assert_eq!(kernel.current_state().unwrap(), current);
    kernel
        .apply(dynamics.decay(&current, 60_010), 60_010)
        .unwrap();
    let after = kernel.current_state().unwrap();
    assert_eq!(after.revision, 2);
    assert_eq!(
        after.attention_for(&scope).unwrap().salience_of("music"),
        0.5
    );
    assert!(after.attention.salience.is_empty());
}

#[test]
fn participation_rejects_a_snapshot_from_another_store_with_the_same_entity() {
    use aelia_domain::{Audience, CommitError, DecisionReason, ParticipationDecision};
    use aelia_infra::storage::{ParticipationCommit, ParticipationError};
    let entity = EntityId::new(ENTITY);
    let other = SqliteStore::in_memory(&entity).unwrap();
    let mut target = SqliteStore::in_memory(&entity).unwrap();
    let snapshot = other.state_snapshot().unwrap();
    let mut decision = ParticipationDecision::new(
        DecisionOutcome::Observe,
        DecisionReason::NotAddressed,
        None,
        Audience::Unknown,
        false,
        None,
    );
    decision.decision_id = "foreign-state".into();
    decision.identity_revision = 1;
    let before = target.head().unwrap();
    let refusal = target.commit_participation(ParticipationCommit {
        decision: &decision,
        proposal: None,
        snapshot: &snapshot,
        cognition: &CognitionConfig::default(),
        now_ms: 1,
        source_key: None,
        message: None,
        policy_revision: None,
        closes_defer: None,
        reviewed_goal: None,
        task_deadline: None,
        task_budget: None,
        checkpoint: None,
    });
    assert!(matches!(
        refusal,
        Err(ParticipationError::Store(CommitError::EntityMismatch))
    ));
    assert_eq!(target.head().unwrap(), before);
}

#[test]
fn adoption_rejects_premature_window_reset_and_cooldown_bypass() {
    let dir = support::private_temp();
    let mut store = open_store(&dir);
    let mut cfg = config();
    cfg.scheduler_cooldown_ms = 5;
    cfg.quota_window_ms = 100;
    cfg.intention_ttl_ms = 20;
    let scheduler = CognitiveScheduler::new(cfg.clone());
    let input = ObservationInput::new("rust", true, false).with_evidence(vec!["turn:1".into()]);
    let mut kernel = StateKernel::new(&mut store, cfg);
    let (_, first) = scheduler
        .form_intention(&kernel.current_state().unwrap(), &input, 10)
        .unwrap();
    kernel.apply(first, 10).unwrap();
    let before = kernel.current_state().unwrap();
    let candidate = |at, scheduler| {
        let mut after = before.clone();
        after.scheduler = scheduler;
        after.updated_at = at;
        let mut proposal = StateProposal::new(
            ProposalOrigin::Intention,
            before.revision,
            vec!["turn:2".into()],
            at,
            after,
        );
        proposal.expires_at = Some(at + 20);
        proposal
    };
    let premature = candidate(
        15,
        SchedulerState {
            last_formed_at: Some(15),
            quota_remaining: 3,
            depth: 1,
            window_started_at: Some(15),
        },
    );
    let during_cooldown = candidate(
        11,
        SchedulerState {
            last_formed_at: Some(11),
            quota_remaining: 2,
            depth: 2,
            window_started_at: Some(10),
        },
    );
    let reset = kernel.apply(premature, 15);
    drop(kernel);
    let mut other = SqliteStore::in_memory(&EntityId::new(ENTITY)).unwrap();
    let mut kernel = StateKernel::new(&mut other, scheduler.config().clone());
    let (_, first) = scheduler
        .form_intention(&kernel.current_state().unwrap(), &input, 10)
        .unwrap();
    kernel.apply(first, 10).unwrap();
    let bypass = kernel.apply(during_cooldown, 15);
    assert_eq!(
        (reset, bypass),
        (
            Err(StateKernelError::InvalidProposal),
            Err(StateKernelError::InvalidProposal)
        )
    );
    assert_eq!(kernel.current_state().unwrap(), before);
    assert_eq!(store.head().unwrap().sequence, 1);
}

#[test]
fn adoption_consumes_exactly_one_slot_and_checks_intention_ttl_and_clocks() {
    let dir = support::private_temp();
    let mut store = open_store(&dir);
    let mut cfg = config();
    cfg.scheduler_cooldown_ms = 5;
    cfg.quota_window_ms = 10;
    cfg.intention_ttl_ms = 7;
    let scheduler = CognitiveScheduler::new(cfg.clone());
    let input = ObservationInput::new("rust", true, false).with_evidence(vec!["source:1".into()]);
    let mut kernel = StateKernel::new(&mut store, cfg);
    let (_, first) = scheduler
        .form_intention(&kernel.current_state().unwrap(), &input, 100)
        .unwrap();
    kernel.apply(first, 100).unwrap();
    let before = kernel.current_state().unwrap();
    let (_, valid) = scheduler.form_intention(&before, &input, 105).unwrap();
    let edits: [fn(&mut StateProposal); 9] = [
        |p| p.after.scheduler.quota_remaining += 1,
        |p| p.after.scheduler.quota_remaining -= 1,
        |p| p.after.scheduler.depth -= 1,
        |p| p.after.scheduler.last_formed_at = None,
        |p| p.after.scheduler.window_started_at = None,
        |p| p.expires_at = None,
        |p| p.expires_at = Some(113),
        |p| p.at = 107,
        |p| p.after.updated_at = 107,
    ];
    for change in edits {
        let mut bad = valid.clone();
        change(&mut bad);
        assert_eq!(
            kernel.apply(bad, 106),
            Err(StateKernelError::InvalidProposal)
        );
        assert_eq!(kernel.current_state().unwrap(), before);
    }
    assert_eq!(
        kernel.apply(valid.clone(), 112),
        Err(StateKernelError::Expired)
    );
    kernel.apply(valid, 106).unwrap();
    let (_, refill) = scheduler
        .form_intention(&kernel.current_state().unwrap(), &input, 110)
        .unwrap();
    kernel.apply(refill, 110).unwrap();
    let after = kernel.current_state().unwrap();
    assert_eq!(
        after.scheduler,
        SchedulerState {
            last_formed_at: Some(110),
            quota_remaining: 3,
            depth: 1,
            window_started_at: Some(110)
        }
    );
    assert_eq!(after.revision, 3);
}

#[test]
fn adoption_enforces_origin_mutation_rules() {
    let dir = support::private_temp();
    let mut store = open_store(&dir);
    let mut kernel = StateKernel::new(&mut store, CognitionConfig::default());

    // Decay may only decay attention: raising a salience under Decay
    // is rejected…
    let mut decay_raise = valid_proposal(0, 10);
    decay_raise.origin = ProposalOrigin::Decay;
    decay_raise
        .after
        .attention
        .salience
        .insert("rust".into(), 0.9);
    assert_eq!(
        kernel.apply(decay_raise, 20),
        Err(StateKernelError::InvalidProposal)
    );

    // …and so is introducing a new topic under Decay.
    let mut decay_new_topic = valid_proposal(0, 10);
    decay_new_topic.origin = ProposalOrigin::Decay;
    decay_new_topic
        .after
        .attention
        .salience
        .insert("music".into(), 0.9);
    assert_eq!(
        kernel.apply(decay_new_topic, 20),
        Err(StateKernelError::InvalidProposal)
    );

    // A pure decay step (salience lowered by the decay pass, scheduler
    // untouched) is legitimate: the dynamics own this transition.
    // Seed rust salience 0.5 via a well-formed Intention adoption first.
    kernel.apply(valid_proposal(0, 10), 10).unwrap();
    let seeded = kernel.current_state().unwrap();
    let mut decay_after = seeded.clone();
    decay_after.attention.salience.insert("rust".into(), 0.25);
    decay_after.updated_at = 20;
    let decay_step = StateProposal::new(
        ProposalOrigin::Decay,
        seeded.revision,
        vec![],
        20,
        decay_after,
    );
    let outcome = kernel.apply(decay_step, 20).unwrap();
    assert_eq!(outcome.revision, seeded.revision + 1);
    assert_eq!(
        kernel
            .current_state()
            .unwrap()
            .attention
            .salience_of("rust"),
        0.25
    );

    // Reset to a fresh store for the remaining origin checks.
    let dir = support::private_temp();
    let mut store = open_store(&dir);
    let mut kernel = StateKernel::new(&mut store, CognitionConfig::default());

    // Decay may not touch scheduler bookkeeping.
    let mut decay_scheduler = valid_proposal(0, 10);
    decay_scheduler.origin = ProposalOrigin::Decay;
    decay_scheduler.after.scheduler = SchedulerState {
        last_formed_at: Some(10),
        quota_remaining: 2,
        depth: 1,
        window_started_at: Some(10),
    };
    assert_eq!(
        kernel.apply(decay_scheduler, 20),
        Err(StateKernelError::InvalidProposal)
    );

    // Observe may not touch scheduler bookkeeping either.
    let mut observe_scheduler = valid_proposal(0, 10);
    observe_scheduler.origin = ProposalOrigin::Observe;
    observe_scheduler.after.scheduler = SchedulerState {
        last_formed_at: Some(10),
        quota_remaining: 2,
        depth: 1,
        window_started_at: Some(10),
    };
    assert_eq!(
        kernel.apply(observe_scheduler, 20),
        Err(StateKernelError::InvalidProposal)
    );

    // Intention proposals must carry evidence (provenance presence).
    let mut unevidenced = valid_proposal(0, 10);
    unevidenced.evidence_refs.clear();
    assert_eq!(
        kernel.apply(unevidenced, 10),
        Err(StateKernelError::InvalidProposal)
    );

    assert_eq!(kernel.current_state().unwrap().revision, 0);

    // The well-formed Intention proposal still adopts.
    let outcome = kernel.apply(valid_proposal(0, 10), 10).unwrap();
    assert_eq!(outcome.revision, 1);
}
