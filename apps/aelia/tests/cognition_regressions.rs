//! Freeze-audit regression tests for cognitive dynamics (TDD red first).
//!
//! Each test pins one confirmed defect:
//! - attention permanently locked at salience 1.0 (no decay/release);
//! - overheard input capturing an empty focus;
//! - decay measuring elapsed time from the last observation instead of
//!   from when affect/salience were set;
//! - focus never released by `decay`;
//! - scheduler quota never refilling, depth never capped;
//! - backwards clocks blocking the scheduler forever;
//! - candidate expiry not propagated to the proposal;
//! - own output answered by the executive (no speaker-identity check).
//!
//! All timestamps are realistic millisecond epoch values; all durations
//! in config/parameters are milliseconds.

mod support;

use aelia_core::cognition::{CognitiveDynamics, ObservationInput};
use aelia_core::executive::scheduler::{CognitiveScheduler, Opportunity, Scheduler, Trigger};
use aelia_core::executive::{CognitiveView, Executive, Observation};
use aelia_domain::{
    ActorId, AffectState, Audience, CognitionConfig, CognitiveState, DecisionOutcome, EntityId,
    Interest, SocialContext,
};

const ENTITY: &str = "aelia";
const BASE_MS: u64 = 1_700_000_000_000;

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

fn scheduler_config(cooldown: u64, quota: u16) -> CognitionConfig {
    let mut cfg = config();
    cfg.scheduler_cooldown_ms = cooldown;
    cfg.scheduler_quota = quota;
    cfg
}

fn state_with(focus: Option<&str>, salience: &[(&str, f32)], updated_at: u64) -> CognitiveState {
    let mut state = CognitiveState::default();
    state.attention.focus_topic = focus.map(str::to_owned);
    for (topic, value) in salience {
        state.attention.salience.insert((*topic).to_owned(), *value);
    }
    state.updated_at = updated_at;
    state
}

fn evaluate_with_speaker(
    speaker: &str,
    text: &str,
    state: &CognitiveState,
    config: &CognitionConfig,
) -> aelia_domain::ParticipationDecision {
    let entity = EntityId::new(ENTITY);
    let social = SocialContext {
        speaker: Some(ActorId::new(speaker)),
        addressed_entity: Some(entity.clone()),
        audience: Audience::Group,
        message: None,
    };
    Executive.evaluate(
        &Observation {
            social: &social,
            text,
            decision_id: "decision-1".into(),
            trigger_refs: vec![],
            evidence_refs: vec![],
            context_ref: None,
        },
        &CognitiveView {
            entity: &entity,
            now: BASE_MS,
            quiet_until: None,
            state,
            identity_revision: 1,
            config,
            grant_refs: &[],
        },
    )
}

#[test]
fn challenger_captures_after_focus_salience_has_decayed() {
    let dynamics = CognitiveDynamics::new(config());
    // Focus pegged at the salience ceiling: the freeze-audit lock.
    let current = state_with(Some("rust"), &[("rust", 1.0)], BASE_MS);
    let input = ObservationInput::new("music and piano please", true, false);

    // Immediate switch: hysteresis still requires the margin, so an
    // equally-maxed challenger does NOT capture instantly.
    let immediate = dynamics.observe(&current, &input, BASE_MS);
    assert_eq!(
        immediate.after.attention.focus_topic.as_deref(),
        Some("rust"),
        "immediate challenger at equal salience must not beat the margin"
    );

    // After an hour the pegged salience has decayed away and the same
    // challenger captures focus.
    let later = dynamics.observe(&current, &input, BASE_MS + 3_600_000);
    assert_eq!(
        later.after.attention.focus_topic.as_deref(),
        Some("music"),
        "focus locked at salience 1.0 must decay so a challenger can capture"
    );
}

#[test]
fn overheard_alone_never_captures_an_empty_focus() {
    let dynamics = CognitiveDynamics::new(config());
    let current = CognitiveState::default();
    let input = ObservationInput::new("rust and cargo", false, false);
    let proposal = dynamics.observe(&current, &input, BASE_MS);
    assert!(
        proposal.after.attention.salience_of("rust") > 0.0,
        "overheard input still registers weak salience"
    );
    assert_eq!(
        proposal.after.attention.focus_topic, None,
        "overheard alone must not capture focus when none exists"
    );
}

#[test]
fn decay_measures_total_elapsed_across_intervening_observations() {
    let dynamics = CognitiveDynamics::new(config()); // affect half-life 100 ms
    let current = CognitiveState {
        affect: AffectState::new(0.8, 0.4),
        updated_at: BASE_MS,
        ..CognitiveState::default()
    };
    // An unrelated observation halfway through the half-life must not
    // restart the decay clock: observe applies decay itself.
    let unrelated = ObservationInput::new("gardening tips", true, false);
    let midway = dynamics.observe(&current, &unrelated, BASE_MS + 50);
    let expected_mid = 0.8 * 0.5f32.powf(0.5);
    assert!(
        (midway.after.affect.valence - expected_mid).abs() < 0.01,
        "observe must apply elapsed affect decay, got {} want ~{}",
        midway.after.affect.valence,
        expected_mid
    );

    // A later decay proposal measures from the last decay application,
    // so the total is still one half-life: 0.8 -> 0.4.
    let settled = dynamics.decay(&midway.after, BASE_MS + 100);
    assert!(
        (settled.after.affect.valence - 0.4).abs() < 0.01,
        "total elapsed decay must compose across observations, got {}",
        settled.after.affect.valence
    );
}

#[test]
fn decay_also_decays_salience() {
    let dynamics = CognitiveDynamics::new(config());
    let current = state_with(Some("rust"), &[("rust", 0.8)], BASE_MS);
    let decayed = dynamics.decay(&current, BASE_MS + 60_000);
    let salience = decayed.after.attention.salience_of("rust");
    assert!(
        (salience - 0.4).abs() < 0.01,
        "one salience half-life (60s default) halves salience, got {salience}"
    );
}

#[test]
fn decay_releases_focus_whose_salience_fell_below_threshold() {
    let dynamics = CognitiveDynamics::new(config());
    let current = state_with(Some("rust"), &[("rust", 0.04)], BASE_MS);
    let decayed = dynamics.decay(&current, BASE_MS + 1_000);
    assert_eq!(
        decayed.after.attention.focus_topic, None,
        "negligible-salience focus must be released by decay"
    );
}

#[test]
fn cognitive_scheduler_backwards_clock_does_not_bypass_cooldown() {
    let scheduler = CognitiveScheduler::new(scheduler_config(60_000, 3));
    let current = CognitiveState::default();
    let input = ObservationInput::new("rust please", true, false);
    let (_candidate, proposal) = scheduler
        .form_intention(&current, &input, BASE_MS)
        .expect("first formation succeeds");
    assert!(
        scheduler
            .form_intention(&proposal.after, &input, BASE_MS - 5_000)
            .is_none()
    );
    assert!(
        scheduler
            .form_intention(&proposal.after, &input, BASE_MS + 59_999)
            .is_none()
    );
    assert!(
        scheduler
            .form_intention(&proposal.after, &input, BASE_MS + 60_000)
            .is_some()
    );
}

#[test]
fn scheduler_proposal_carries_the_candidate_expiry() {
    let scheduler = CognitiveScheduler::new(scheduler_config(60_000, 3));
    let current = CognitiveState::default();
    let input = ObservationInput::new("rust please", true, false);
    let (candidate, proposal) = scheduler
        .form_intention(&current, &input, BASE_MS)
        .expect("formation succeeds");
    assert_eq!(
        proposal.expires_at,
        Some(candidate.expires_at),
        "candidate expiry must propagate to the adoption proposal"
    );
}

#[test]
fn scheduler_quota_refills_after_its_window_and_resets_depth() {
    // Quota 1, cooldown 1s: second formation inside the window is
    // quota-blocked; after the declared window (60s default) the quota
    // refills and the chain depth resets.
    let scheduler = CognitiveScheduler::new(scheduler_config(1_000, 1));
    let current = CognitiveState::default();
    let input = ObservationInput::new("rust please", true, false);
    let (_candidate, proposal) = scheduler
        .form_intention(&current, &input, BASE_MS)
        .expect("first formation succeeds");
    assert_eq!(proposal.after.scheduler.quota_remaining, 0);

    assert!(
        scheduler
            .form_intention(&proposal.after, &input, BASE_MS + 1_000)
            .is_none(),
        "quota exhausted inside the window must block"
    );

    let (candidate, refilled) = scheduler
        .form_intention(&proposal.after, &input, BASE_MS + 61_000)
        .expect("quota must refill after the declared window");
    assert_eq!(candidate.depth, 0, "window refill resets chain depth");
    assert_eq!(refilled.after.scheduler.quota_remaining, 0);
    assert_eq!(refilled.after.scheduler.depth, 1);
}

#[test]
fn scheduler_depth_is_capped() {
    // Generous quota, 1s cooldown: formations succeed until the depth
    // cap (declared default 8), then stop even though quota remains.
    // The constructor quota must come from CognitionConfig so the
    // productive path cannot mint quota the kernel would reject.
    let mut cfg = config();
    cfg.scheduler_quota = 100;
    cfg.scheduler_max_depth = 8;
    cfg.scheduler_cooldown_ms = 1_000;
    let scheduler = CognitiveScheduler::new(cfg);
    let input = ObservationInput::new("rust please", true, false);
    let mut state = CognitiveState::default();
    let mut formed = 0u64;
    let mut blocked_at_cap = false;
    for step in 0..20u64 {
        match scheduler.form_intention(&state, &input, BASE_MS + step * 1_000) {
            Some((_candidate, proposal)) => {
                state = proposal.after;
                formed += 1;
            }
            None => {
                blocked_at_cap = true;
                break;
            }
        }
    }
    assert!(blocked_at_cap, "depth must be cap-checked");
    assert_eq!(formed, 8, "default depth cap is 8 formations per window");
    assert!(
        state.scheduler.quota_remaining > 0,
        "cap blocks before quota"
    );
}

#[test]
fn executive_never_answers_its_own_output() {
    let cfg = config();
    let state = CognitiveState::default();
    // Speaker identity == the entity itself: own output, even when
    // addressed to itself with an interest-matching text.
    let decision = evaluate_with_speaker(ENTITY, "rust please", &state, &cfg);
    assert_eq!(
        decision.outcome,
        DecisionOutcome::Observe,
        "own-output speaker must be observed, not answered"
    );
    assert_eq!(decision.recipient, None);
    assert!(!decision.needs_reasoning);
}

#[test]
fn timer_scheduler_backwards_clock_is_not_blocked() {
    let mut scheduler = Scheduler::new(10, 2);
    assert!(
        scheduler
            .choose(Trigger::Timer, Opportunity::ReviewPendingGoals, 100)
            .is_some()
    );
    assert!(
        scheduler
            .choose(Trigger::Timer, Opportunity::ReviewPendingGoals, 50)
            .is_some(),
        "backwards clock must not block the timer scheduler forever"
    );
}
