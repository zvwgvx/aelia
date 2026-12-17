#![forbid(unsafe_code)]

//! Long-lived Task 8 controller slice.
//!
//! Adopted cognitive state, participation decisions and required ingress
//! checkpoints share the canonical transaction boundary. Raw input and
//! local output remain volatile; platform ingress cannot invoke a local
//! engine or a sender.

use crate::cognition_memory::{AttemptMemoryBudget, RecallSender, RecallSink, memory_error};
use aelia_core::cognition::{
    CognitiveDynamics, ObservationInput, TopicPriority, valid_semantic_topic,
};
use aelia_core::executive::{CognitiveView, Executive, Observation, SocialMeaning};
use aelia_core::investigation::{InvestigationError, InvestigationPlan, InvestigationReport};
use aelia_core::lifecycle::{Availability, Capability, Lifecycle, LifecycleState};
use aelia_core::perception::{IngressDecision, PerceptionPolicy};
use aelia_core::ports::perception::IngressPort;
use aelia_core::scheduler::CognitiveScheduler;
use aelia_core::state_kernel::{StateKernel, StateKernelError, StateStore};
use aelia_core::tasks::TransitionError;
use aelia_domain::{
    ActorId, AppConfig, AttemptRef, AttemptResult, Audience, CheckpointTransition, CognitionConfig,
    CognitiveState, CommitError, ConversationScope, DecisionFactor, DecisionOutcome,
    DecisionReason, DeliveryId, EngineCancelStatus, EngineFailure, EngineHealth, EnginePort,
    EngineRequest, EngineResult, EntityId, ExecutionBudget, IngressError, IngressReceipt, Interest,
    LocalPresentationIntent, LocalPresentationReceipt, LocalTerminal, MessageContent, MessageEvent,
    MessageMetadata, MessageOperation, Origin, ParticipationDecision, PerceptionAudience,
    PerceptionConfig, Platform, PlatformReceipt, ProviderError, ReplyReference, RouteId,
    SocialContext, StateProposal, TaskCommand, TaskId, TaskOutcome, TaskState, valid_perception_id,
};
use aelia_infra::storage::{
    ActionGateway, DeliveryError, DispatchClaim, EngineAttemptDiagnostic, GoalSpec,
    LocalDispatchClaim, LocalPresentationDraft, LocalRenderCompletion, ParticipationCommit,
    ParticipationError, ParticipationRecord, SqliteStore, TaskCommitError, message_source_key,
    target_for,
};
use std::{
    collections::VecDeque,
    fmt,
    time::{Duration, Instant},
};

const MAX_MESSAGE_BYTES: usize = 16_384;
const MAX_MENTIONS: usize = 128;
const MAX_DEFERRED_TEXTS: usize = 32;
const DEFERRED_TEXT_TTL_MS: u64 = 300_000;
const MAX_WORKING_BYTES: usize = 4 * 1024 * 1024;
const WORKING_CONTEXT_TTL_MS: u64 = 900_000;

pub struct DisabledEngine;

impl EnginePort for DisabledEngine {
    fn execute(&mut self, _: &EngineRequest) -> Result<EngineResult, ProviderError> {
        Err(ProviderError::Disabled)
    }
    fn cancel(&mut self, _: aelia_domain::AttemptRef) -> Result<EngineCancelStatus, ProviderError> {
        Err(ProviderError::Disabled)
    }
    fn health(&self) -> Result<EngineHealth, ProviderError> {
        Ok(EngineHealth::Unavailable)
    }
}

/// Controller-local configuration for the hermetic slice.
#[derive(Clone, Debug, PartialEq)]
pub struct ControllerConfig {
    pub entity: EntityId,
    pub deadline_ms: u64,
    pub max_output_tokens: u32,
    pub context_bytes: usize,
    pub cognition: CognitionConfig,
    pub perception: PerceptionConfig,
    pub semantic_dialogue: bool,
    decision_public_topics: Vec<String>,
    decision_policy: aelia_domain::DecisionPolicy,
}

impl ControllerConfig {
    pub fn new(entity: EntityId, deadline_ms: u64) -> Self {
        Self {
            entity,
            deadline_ms,
            max_output_tokens: 1_024,
            context_bytes: 32_768,
            cognition: default_cognition_config(),
            perception: PerceptionConfig::default(),
            semantic_dialogue: false,
            decision_public_topics: Vec::new(),
            decision_policy: aelia_domain::DecisionPolicy::default(),
        }
    }

    pub fn from_app(config: &AppConfig) -> Result<Self, ControllerError> {
        let mut cognition = default_cognition_config();
        let live_dialogue = config.engine.route(RouteId::AgentPrimary).is_enabled();
        if live_dialogue || !config.cognition.interests.is_empty() {
            cognition.interests = config
                .cognition
                .interests
                .iter()
                .map(|topic| Interest::new(topic, &[topic.as_str()]))
                .collect();
        }
        let threshold = config.cognition.attention_salience_threshold;
        if threshold > 100 {
            return Err(ControllerError::InvalidInput);
        }
        if threshold != 0 {
            cognition.engagement_salience_threshold = threshold as f32 / 100.0;
        }
        let route = config.engine.route(RouteId::AgentPrimary);
        let mut controller = Self::new(config.core.entity_id.clone(), route.deadline_ms)
            .with_cognition(cognition)
            .with_perception(config.perception.clone());
        controller.semantic_dialogue = live_dialogue;
        if config
            .cognition
            .decision_public_topics
            .iter()
            .any(|topic| !valid_semantic_topic(topic))
        {
            return Err(ControllerError::InvalidInput);
        }
        controller.decision_public_topics = config.cognition.decision_public_topics.clone();
        controller.decision_policy = config.cognition.decision_policy;
        if let Some(tokens) = route.max_output_tokens {
            controller.max_output_tokens =
                u32::try_from(tokens).map_err(|_| ControllerError::InvalidInput)?;
        }
        Ok(controller)
    }

    pub fn with_cognition(mut self, cognition: CognitionConfig) -> Self {
        self.cognition = cognition;
        self
    }

    pub fn with_perception(mut self, perception: PerceptionConfig) -> Self {
        self.perception = perception;
        self
    }
}

/// Declared local interests for the controller slice.
pub fn default_cognition_config() -> CognitionConfig {
    CognitionConfig::new(
        vec![
            Interest::new("rust", &["rust", "cargo"]),
            Interest::new(
                "conversation",
                &[
                    "help",
                    "can you",
                    "question",
                    "time",
                    "request",
                    "synthetic",
                ],
            ),
            Interest::new("greeting", &["hello"]),
        ],
        0.25,
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TickOutcome {
    Idle,
    Observed,
    Deferred,
    Responded,
    Acted,
    Degraded,
}

pub struct LocalSubmission {
    pub speaker: String,
    pub addressed: Option<String>,
    pub text: String,
    pub request_id: String,
}

impl LocalSubmission {
    pub const MAX_TEXT_BYTES: usize = MAX_MESSAGE_BYTES;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalTurnStatus {
    DecisionOnly,
    LocalReply,
    EngineReply,
    EngineNoOutput,
    Duplicate,
    Degraded,
    Failed,
    Uncertain,
    Timeout,
    Fenced,
    Refused,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct SettledEngineAttempt {
    pub attempt_id: u64,
    pub fence: u64,
    pub usage_tokens: Option<u64>,
    pub call_latency_us: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestOutcome {
    pub decision: ParticipationDecision,
    pub sequence: u64,
    pub state_revision: u64,
    pub task_id: Option<TaskId>,
    pub local_output: Option<String>,
    pub engine_error: Option<String>,
    pub status: LocalTurnStatus,
    pub engine_attempt: Option<SettledEngineAttempt>,
    pub presentation: Option<LocalPresentationIntent>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ControllerError {
    Paused,
    InvalidInput,
    Store(CommitError),
    State(StateKernelError),
    Task(TransitionError),
}

impl fmt::Display for ControllerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Paused => write!(f, "controller is paused"),
            Self::InvalidInput => write!(f, "invalid controller input"),
            Self::Store(CommitError::Busy) => write!(f, "Retryable: canonical store is busy"),
            Self::Store(error) => write!(f, "{error}"),
            Self::State(error) => write!(f, "state kernel: {error}"),
            Self::Task(error) => write!(f, "local task: {error:?}"),
        }
    }
}

impl std::error::Error for ControllerError {}

impl From<StateKernelError> for ControllerError {
    fn from(error: StateKernelError) -> Self {
        Self::State(error)
    }
}

impl From<CommitError> for ControllerError {
    fn from(error: CommitError) -> Self {
        Self::Store(error)
    }
}

impl From<TaskCommitError> for ControllerError {
    fn from(error: TaskCommitError) -> Self {
        match error {
            TaskCommitError::Store(error) => Self::Store(error),
            TaskCommitError::Transition(error) => Self::Task(error),
        }
    }
}

impl From<ParticipationError> for ControllerError {
    fn from(error: ParticipationError) -> Self {
        match error {
            ParticipationError::Store(error) => Self::Store(error),
            ParticipationError::State(error) => Self::State(error),
            ParticipationError::Task(error) => Self::Task(error),
        }
    }
}

impl From<DeliveryError> for ControllerError {
    fn from(error: DeliveryError) -> Self {
        match error {
            DeliveryError::Store(error) => Self::Store(error),
            DeliveryError::Stale | DeliveryError::NotPending => {
                Self::Task(TransitionError::StaleAttempt)
            }
            _ => Self::InvalidInput,
        }
    }
}

impl From<ControllerError> for IngressError {
    fn from(error: ControllerError) -> Self {
        match error {
            ControllerError::Paused
            | ControllerError::State(
                StateKernelError::Busy | StateKernelError::StaleRevision { .. },
            ) => Self::Retryable,
            ControllerError::InvalidInput => Self::Invalid,
            ControllerError::Store(error) => error.into(),
            _ => Self::Unavailable,
        }
    }
}

#[derive(Clone, Copy)]
enum InputAuthority {
    Local,
    Platform(IngressDecision),
}

#[derive(Default)]
struct LocalTurnOptions<'a> {
    deadline: Option<u64>,
    memory_query: Option<&'a str>,
    chat_session: Option<u64>,
    terminal: Option<LocalTerminal>,
    decision: Option<crate::cognitive_decision::DecisionResult>,
    disclosure: Option<&'a crate::cognitive_decision::DecisionTurnMetadata>,
}

struct Turn<'a> {
    social: SocialContext,
    text: Option<&'a str>,
    origin: Origin,
    authority: InputAuthority,
    evidence: &'a str,
    source_key: Option<&'a str>,
    deadline: Option<u64>,
    closes_defer: Option<&'a str>,
    checkpoint: Option<&'a CheckpointTransition>,
    memory_query: Option<&'a str>,
    chat_session: Option<u64>,
    terminal: Option<LocalTerminal>,
    decision: Option<crate::cognitive_decision::DecisionResult>,
    disclosure: Option<&'a crate::cognitive_decision::DecisionTurnMetadata>,
}

#[derive(Clone)]
pub(crate) struct DeferredText {
    decision_id: String,
    pub(crate) expires_at: u64,
    social: SocialContext,
    text: String,
    authority: InputAuthority,
    memory_query: Option<String>,
    chat_session: Option<u64>,
    pub(crate) terminal: Option<LocalTerminal>,
    disclosure: Option<crate::cognitive_decision::DecisionTurnMetadata>,
    identity_revision: u64,
}

struct WorkingItem {
    session: u64,
    observed_at: u64,
    sequence: u64,
    input: bool,
    disclosure: Option<crate::cognitive_decision::DecisionTurnMetadata>,
    speaker: Option<ActorId>,
    addressed: Option<String>,
    text: String,
}

impl WorkingItem {
    fn size(&self) -> usize {
        self.speaker
            .as_ref()
            .map_or(0, |speaker| speaker.as_str().len())
            + self.addressed.as_ref().map_or(0, String::len)
            + self.text.len()
    }
}

pub(crate) struct IngressPrefixSnapshot {
    deferred: VecDeque<DeferredText>,
    decision: Option<ParticipationDecision>,
}

/// Long-lived controller over one canonical store.
///
/// The store is owned so the controller can outlive the caller's handle
/// scope (boot in one function, ingest later). Dropping the controller
/// drops the store and releases the single-writer lock.
pub struct Controller<E: EnginePort> {
    config: ControllerConfig,
    store: SqliteStore,
    dynamics: CognitiveDynamics,
    scheduler: CognitiveScheduler,
    executive: Executive,
    engine: Option<E>,
    engine_available: bool,
    engine_busy: bool,
    pending_engine: Option<(EngineRequest, IngestOutcome, Option<String>)>,
    working: VecDeque<WorkingItem>,
    pending_local_reply: Option<(AttemptRef, Option<u64>, Option<LocalTerminal>)>,
    pending_attention: Option<(DeliveryId, LocalTerminal, StateProposal)>,
    memory_read_binding: Option<aelia_domain::MemoryBinding>,
    memory: Option<(
        aelia_domain::MemoryBinding,
        Box<dyn aelia_core::ports::memory::MemoryKernel + Send>,
    )>,
    lifecycle: Lifecycle,
    quiet_until: Option<u64>,
    last_decision: Option<ParticipationDecision>,
    last_tick_turn: Option<(IngestOutcome, Option<LocalTerminal>)>,
    deferred: VecDeque<DeferredText>,
}

impl<E: EnginePort> Controller<E> {
    /// Boot over an owned canonical store. Fails if the store belongs to a
    /// different entity, or if the adopted cognitive row cannot be read
    /// truthfully (missing/corrupt surfaces `Unavailable` via the kernel).
    pub fn boot(
        config: ControllerConfig,
        store: SqliteStore,
        engine: E,
    ) -> Result<Self, StateKernelError> {
        let now = store.current_state()?.updated_at;
        Self::boot_at(config, store, engine, now)
    }

    pub fn boot_at(
        config: ControllerConfig,
        mut store: SqliteStore,
        engine: E,
        now: u64,
    ) -> Result<Self, StateKernelError> {
        if store.entity() != &config.entity || config.deadline_ms == 0 {
            return Err(StateKernelError::Unavailable);
        }
        let current = store.current_state()?;
        store
            .identity_projection()
            .map_err(|_| StateKernelError::Unavailable)?;
        let paused = store
            .controller_paused()
            .map_err(|_| StateKernelError::Unavailable)?;
        store
            .recover_platform_deliveries()
            .map_err(|_| StateKernelError::Unavailable)?;
        store
            .recover_local_presentations(now.max(current.updated_at))
            .map_err(|_| StateKernelError::Unavailable)?;
        store
            .recover_model_refreshes()
            .map_err(|_| StateKernelError::Unavailable)?;
        store
            .recover_volatile_attempts(now.max(current.updated_at))
            .map_err(|_| StateKernelError::Unavailable)?;
        let last_decision = store
            .last_participation()
            .map_err(|_| StateKernelError::Unavailable)?
            .map(|record| record.decision);
        let cognition = config.cognition.clone();
        let mut lifecycle = Lifecycle::new(false);
        lifecycle
            .begin_recovery()
            .map_err(|_| StateKernelError::Unavailable)?;
        let availability = engine_availability(&engine);
        lifecycle
            .finish_recovery(availability)
            .map_err(|_| StateKernelError::Unavailable)?;
        if paused {
            lifecycle
                .pause()
                .map_err(|_| StateKernelError::Unavailable)?;
        }
        Ok(Self {
            config,
            store,
            dynamics: CognitiveDynamics::new(cognition.clone()),
            scheduler: CognitiveScheduler::new(cognition),
            executive: Executive,
            engine: Some(engine),
            engine_available: availability.engine,
            engine_busy: false,
            pending_engine: None,
            working: VecDeque::new(),
            pending_local_reply: None,
            pending_attention: None,
            memory_read_binding: None,
            memory: None,
            lifecycle,
            quiet_until: None,
            last_decision,
            last_tick_turn: None,
            deferred: VecDeque::new(),
        })
    }

    pub fn pause(&mut self) -> Result<(), ControllerError> {
        if self.lifecycle.state() != LifecycleState::Paused {
            self.lifecycle
                .pause()
                .map_err(|_| ControllerError::InvalidInput)?;
        }
        let result = self
            .store
            .set_controller_paused(true)
            .map_err(ControllerError::from);
        self.note_failure(&result);
        result
    }

    pub fn resume(&mut self) -> Result<(), ControllerError> {
        if self.lifecycle.state() == LifecycleState::Ready {
            return Ok(());
        }
        let recovered = (|| {
            self.store.storage_health()?;
            self.store.set_controller_paused(false)?;
            Ok::<(), ControllerError>(())
        })();
        self.note_failure(&recovered);
        recovered?;
        self.lifecycle
            .begin_recovery()
            .map_err(|_| ControllerError::InvalidInput)?;
        let health = self.current_availability();
        self.lifecycle
            .finish_recovery(health)
            .map_err(|_| ControllerError::Store(CommitError::Unavailable))
    }

    pub fn health(&self) -> &'static str {
        match self.lifecycle.state() {
            LifecycleState::Booting => "booting",
            LifecycleState::Recovering => "recovering",
            LifecycleState::Paused => "paused",
            LifecycleState::Draining => "draining",
            LifecycleState::Stopped => "stopped",
            LifecycleState::Ready if self.lifecycle.allows(Capability::LocalText) => "ready",
            LifecycleState::Ready | LifecycleState::Degraded => "degraded",
        }
    }

    pub fn admits_observation(&self) -> bool {
        self.lifecycle.allows(Capability::LocalText)
    }

    pub(crate) fn lifecycle_state(&self) -> LifecycleState {
        self.lifecycle.state()
    }

    pub(crate) fn admits_reasoning(&self) -> bool {
        self.lifecycle.allows(Capability::Reasoning)
    }

    fn current_availability(&self) -> Availability {
        self.engine.as_ref().map_or(
            Availability {
                canonical_store: true,
                authority: true,
                engine: self.engine_available && !self.engine_busy,
            },
            engine_availability,
        )
    }

    pub(crate) fn take_engine(&mut self) -> Option<E> {
        self.engine.take()
    }

    pub(crate) fn take_engine_work(
        &mut self,
    ) -> Option<(EngineRequest, IngestOutcome, Option<String>)> {
        self.pending_engine.take()
    }

    pub(crate) fn authorize_engine_dispatch(
        &self,
        request: &EngineRequest,
        now: u64,
    ) -> Result<(), ControllerError> {
        self.require_ready()?;
        let stale = ControllerError::Task(TransitionError::StaleAttempt);
        let record = self
            .store
            .task(request.attempt.task_id)?
            .ok_or_else(|| stale.clone())?;
        let context = record.context.ok_or_else(|| stale.clone())?;
        if request.entity != self.config.entity
            || record.state != TaskState::Running
            || record.attempt != request.attempt.attempt_id
            || record.fence != request.attempt.fence
            || record.deadline != request.deadline_unix_ms
            || context.context_ref.as_deref() != Some(request.context_ref.as_str())
            || context.identity_revision != request.identity_revision
            || context.state_revision != request.state_revision
            || context.budget.max_output_tokens != request.max_output_tokens
            || self.store.identity_revision()? != request.identity_revision
            || self.store.current_state()?.revision != request.state_revision
        {
            return Err(stale);
        }
        if now >= record.deadline {
            return Err(ControllerError::Task(TransitionError::DeadlineExpired));
        }
        Ok(())
    }

    pub(crate) fn attach_memory_read_binding(
        &mut self,
        binding: aelia_domain::MemoryBinding,
    ) -> Result<(), ControllerError> {
        if self.memory.is_some()
            || self.memory_read_binding.is_some()
            || binding.conversation.is_some()
        {
            return Err(ControllerError::InvalidInput);
        }
        self.store.validate_provider_binding(&binding)?;
        self.memory_read_binding = Some(binding);
        Ok(())
    }

    pub(crate) fn set_worker_busy(&mut self, busy: bool) {
        self.engine_busy = busy;
        if self.engine.is_none() && self.admits_observation() {
            self.lifecycle.update_health(self.current_availability());
        }
    }

    pub(crate) fn disable_cognition(&mut self) {
        self.engine_available = false;
        if self.admits_observation() {
            self.lifecycle.update_health(self.current_availability());
        }
    }

    pub(crate) fn prepare_decision(
        &self,
        turn: &LocalSubmission,
        session: Option<u64>,
        now: u64,
        disclosure: &crate::cognitive_decision::DecisionTurnMetadata,
    ) -> Result<Option<crate::cognitive_decision::DecisionWork>, ControllerError> {
        use crate::cognitive_decision::{ConversationTurn, LocalAudience};
        self.require_ready()?;
        if !valid_perception_id(&turn.speaker)
            || turn
                .addressed
                .as_deref()
                .is_some_and(|id| !valid_perception_id(id))
            || !valid_perception_id(&turn.request_id)
            || turn.text.trim().is_empty()
            || turn.text.len() > MAX_MESSAGE_BYTES
        {
            return Err(ControllerError::InvalidInput);
        }
        let source = format!("local:{}", turn.request_id);
        if !valid_perception_id(&source) {
            return Err(ControllerError::InvalidInput);
        }
        if turn.speaker == self.config.entity.as_str()
            || self.store.participation_for_source(&source)?.is_some()
        {
            return Ok(None);
        }
        let current = self.store.current_state()?;
        let identity_revision = self.store.identity_revision()?;
        let topics = self.config.decision_public_topics.clone();
        let audience = local_social_audience(Some(disclosure), Some(&turn.speaker));
        let entity = self.config.entity.as_str();
        let mut aliases = std::collections::BTreeMap::new();
        let mut alias = |actual: &str| -> String {
            if actual == entity {
                return "entity".into();
            }
            let next = aliases.len();
            aliases
                .entry(actual.to_owned())
                .or_insert_with(|| format!("participant-{next}"))
                .clone()
        };
        let speaker = alias(&turn.speaker);
        let recipient = turn.addressed.as_deref().map(&mut alias);
        let mut history = Vec::new();
        for item in &self.working {
            let (Some(meta), Some(actor)) = (&item.disclosure, &item.speaker) else {
                continue;
            };
            if Some(item.session) != session
                || disclosure.line.is_some() && disclosure.line == meta.line
                || now.saturating_sub(item.observed_at) >= WORKING_CONTEXT_TTL_MS
                || meta.topology.audience != disclosure.topology.audience
                || match audience {
                    Audience::Participant(_) => {
                        turn.addressed.is_none()
                            || actor.as_str() != turn.speaker
                            || item.addressed != turn.addressed
                    }
                    Audience::Unknown => true,
                    Audience::Group => false,
                }
            {
                continue;
            }
            let related = turn.addressed.as_deref() == Some(actor.as_str())
                || item.addressed.as_deref() == Some(turn.speaker.as_str());
            let number = meta.line.unwrap_or(item.sequence);
            let directly_referenced =
                disclosure.topology.reply_to.is_some() && disclosure.topology.reply_to == meta.line;
            history.push(ConversationTurn {
                turn: number,
                speaker: alias(actor.as_str()),
                recipient: item.addressed.as_deref().map(&mut alias),
                audience: meta.topology.audience,
                reply_to: meta.topology.reply_to,
                observation: item.text.clone(),
                importance: if directly_referenced {
                    4
                } else if related {
                    3
                } else if actor.as_str() == turn.speaker {
                    2
                } else {
                    1
                },
            });
        }
        if disclosure.topology.reply_to.is_some()
            && !history.iter().any(|item| item.importance == 4)
        {
            return Err(ControllerError::InvalidInput);
        }
        let connected_history = disclosure.topology.reply_to.is_some()
            || (matches!(audience, Audience::Group)
                && history.iter().any(|turn| turn.speaker != speaker));
        let audience_name = match audience {
            Audience::Group => LocalAudience::Group,
            Audience::Participant(_) => LocalAudience::Direct,
            Audience::Unknown => LocalAudience::Unknown,
        };
        let state = std::collections::BTreeMap::from([
            ("observation".into(), turn.text.clone()),
            (
                "attribution".into(),
                serde_json::json!({
                    "speaker": speaker, "recipient": recipient, "audience": audience_name,
                    "reply_to": disclosure.topology.reply_to,
                })
                .to_string(),
            ),
            (
                "activity".into(),
                format!(
                    "busy={}; quiet={}",
                    self.engine_busy,
                    self.quiet_until.is_some_and(|until| now < until),
                ),
            ),
            (
                "public_focus".into(),
                current
                    .attention
                    .focus_topic
                    .as_ref()
                    .filter(|topic| topics.contains(topic))
                    .cloned()
                    .unwrap_or_default(),
            ),
        ]);
        Ok(Some(crate::cognitive_decision::DecisionWork {
            request: aelia_domain::DecisionRequest {
                route: RouteId::CognitiveDecision,
                model: aelia_domain::SYSTEM_ONE_MODEL.into(),
                state,
                questions: aelia_core::cognitive_decision::questions(&topics),
            },
            topics,
            history,
            connected_history,
            policy: self.config.decision_policy,
            state_revision: current.revision,
            identity_revision,
        }))
    }

    pub(crate) fn defer_cognition(
        &mut self,
        turn: &LocalSubmission,
        chat_session: Option<u64>,
        terminal: Option<LocalTerminal>,
        now: u64,
        decision: Option<crate::cognitive_decision::DecisionResult>,
        disclosure: Option<&crate::cognitive_decision::DecisionTurnMetadata>,
    ) -> Result<IngestOutcome, ControllerError> {
        self.ingest_local_turn(
            Some(&turn.speaker),
            turn.addressed.as_deref(),
            &turn.text,
            &turn.request_id,
            LocalTurnOptions {
                chat_session,
                terminal,
                decision,
                disclosure,
                ..LocalTurnOptions::default()
            },
            || now,
        )
    }

    pub(crate) fn prepare_reassessment(
        &self,
        now: u64,
    ) -> Result<Option<(DeferredText, crate::cognitive_decision::DecisionWork)>, ControllerError>
    {
        if self.engine_busy
            || self.pending_engine.is_some()
            || self.semantic_dispatch_pending(now)
            || self.quiet_until.is_some_and(|until| now < until)
            || !self
                .deferred
                .iter()
                .any(|entry| entry.disclosure.is_some() && entry.expires_at > now)
        {
            return Ok(None);
        }
        let Some(pending) = self
            .store
            .next_defer()?
            .filter(|pending| pending.decision.revisit_at.is_some_and(|due| due <= now))
        else {
            return Ok(None);
        };
        let Some(entry) = self.deferred.iter().find(|entry| {
            entry.decision_id == pending.decision.decision_id && entry.expires_at > now
        }) else {
            return Ok(None);
        };
        let (Some(disclosure), Some(speaker)) = (&entry.disclosure, &entry.social.speaker) else {
            return Ok(None);
        };
        if self.store.identity_revision()? != entry.identity_revision {
            return Ok(None);
        }
        let input = LocalSubmission {
            speaker: speaker.as_str().into(),
            addressed: entry
                .social
                .addressed_entity
                .as_ref()
                .map(|id| id.as_str().into()),
            text: entry.text.clone(),
            request_id: format!("revisit:{}", entry.decision_id),
        };
        let Some(mut work) = self.prepare_decision(&input, entry.chat_session, now, disclosure)?
        else {
            return Ok(None);
        };
        work.request.state.insert("reassessment".into(), "This observation was deferred and is being reconsidered now. Use the current activity and intervening eligible turns; do not repeat the previous disposition merely because it was deferred.".into());
        Ok(Some((entry.clone(), work)))
    }

    pub(crate) fn cancel_reassessment(&mut self, entry: &DeferredText) {
        self.deferred
            .retain(|pending| pending.decision_id != entry.decision_id);
    }

    pub(crate) fn finish_reassessment(
        &mut self,
        entry: &DeferredText,
        now: u64,
        result: crate::cognitive_decision::DecisionResult,
    ) -> Result<IngestOutcome, ControllerError> {
        self.require_ready()?;
        let result = if now >= entry.expires_at
            || self.store.identity_revision()? != entry.identity_revision
        {
            Err(aelia_domain::InferenceFailureKind::Cancelled)
        } else {
            result
        };
        let turn = Turn {
            social: entry.social.clone(),
            text: result.as_ref().ok().map(|_| entry.text.as_str()),
            origin: Origin::External,
            authority: entry.authority,
            evidence: &entry.decision_id,
            source_key: None,
            deadline: Some(entry.expires_at),
            closes_defer: Some(&entry.decision_id),
            checkpoint: None,
            memory_query: entry.memory_query.as_deref(),
            chat_session: entry.chat_session,
            terminal: entry.terminal,
            decision: Some(result),
            disclosure: None,
        };
        let result = self.evaluate_turn(turn, || now);
        self.note_failure(&result);
        result
    }

    pub(crate) fn close_local_presentations(&mut self, now: u64) -> Result<(), ControllerError> {
        let result = self
            .store
            .recover_local_presentations(now)
            .map_err(ControllerError::from);
        self.note_failure(&result);
        result
    }

    pub(crate) fn stop(&mut self) {
        if self.lifecycle.drain().is_ok() {
            let _ = self.lifecycle.stop();
        }
    }

    fn require_ready(&self) -> Result<(), ControllerError> {
        if self.lifecycle.state() == LifecycleState::Paused {
            return Err(ControllerError::Paused);
        }
        if !self.admits_observation() {
            return Err(CommitError::Unavailable.into());
        }
        Ok(())
    }

    pub(crate) fn propose_local_goal_review(
        &mut self,
        goal: &str,
        now: u64,
    ) -> Result<(), ControllerError> {
        self.require_ready()?;
        let result = self
            .store
            .propose_goal(
                goal,
                GoalSpec {
                    initiator: "local-operator".into(),
                    priority: 0,
                    deadline_ms: None,
                    criterion_sequence: None,
                    review_budget: 1,
                },
                now,
            )
            .map(|_| ())
            .map_err(|error| ControllerError::Store(error.into()));
        self.note_failure(&result);
        result
    }

    pub fn set_quiet_until(&mut self, end_ms: u64) {
        self.quiet_until = Some(end_ms);
    }

    /// Currently adopted snapshot, read through the StateKernel over the
    /// owned store. Missing/corrupt rows surface `Unavailable`.
    pub fn current_state(&self) -> Result<CognitiveState, StateKernelError> {
        self.store.current_state()
    }

    pub(crate) fn claim_memory_work(
        &mut self,
        binding: &aelia_domain::MemoryBinding,
        now: u64,
    ) -> Result<Option<aelia_infra::provider::hindsight_worker::MemoryWork>, CommitError> {
        if !self.admits_observation() {
            return Ok(None);
        }
        let result = aelia_infra::provider::hindsight_worker::claim_memory_work(
            &mut self.store,
            binding,
            now,
            30_000,
        );
        if matches!(&result, Err(CommitError::Unavailable)) {
            self.lifecycle.update_health(Availability::default());
        }
        result
    }

    pub(crate) fn settle_memory_work(
        &mut self,
        completion: &aelia_infra::provider::hindsight_worker::MemoryCompletion,
        now: u64,
    ) -> Result<(), CommitError> {
        let result = aelia_infra::provider::hindsight_worker::settle_memory_work(
            &mut self.store,
            completion,
            now,
        );
        if result == Err(CommitError::Unavailable) {
            self.lifecycle.update_health(Availability::default());
        }
        result
    }

    pub fn perception_config(&self) -> &PerceptionConfig {
        &self.config.perception
    }

    pub fn last_decision(&self) -> Option<&ParticipationDecision> {
        self.last_decision.as_ref()
    }

    pub fn pending_defer(&self) -> Result<Option<ParticipationRecord>, CommitError> {
        self.store.next_defer()
    }

    pub fn investigate_memory(
        &self,
        attempt: aelia_domain::AttemptRef,
        memory: &mut (impl aelia_core::ports::memory::MemoryKernel + ?Sized),
        binding: &aelia_domain::MemoryBinding,
        query: &str,
        budget: aelia_domain::MemoryReadBudget,
        mut now: impl FnMut() -> u64,
    ) -> Result<Vec<aelia_core::context::Evidence>, ProviderError> {
        if !budget.is_valid() {
            return Err(ProviderError::InvalidRequest);
        }
        let context = self.memory_eligibility(attempt, binding, now())?;
        let results = memory.recall(binding, query, budget)?;
        if self.memory_eligibility(attempt, binding, now())? != context {
            return Err(ProviderError::StaleAttempt);
        }
        Ok(self
            .filter_attempt_evidence(binding, budget, results, &[])?
            .into_iter()
            .map(|item| {
                aelia_core::context::Evidence::from_retained(
                    &self.config.entity,
                    &item.provenance,
                    &item.text,
                )
            })
            .collect())
    }

    pub fn recall_attempt_memory(
        &self,
        request: &aelia_domain::EngineMemoryRequest,
        memory: &mut (impl aelia_core::ports::memory::MemoryKernel + ?Sized),
        binding: &aelia_domain::MemoryBinding,
        budget: aelia_domain::MemoryReadBudget,
        timeout: Duration,
        now: impl FnMut() -> u64,
    ) -> Result<Vec<aelia_domain::EngineMemoryEvidence>, InvestigationError> {
        self.select_attempt_memory(request, memory, binding, (budget, &[]), timeout, now)
    }

    fn select_attempt_memory(
        &self,
        request: &aelia_domain::EngineMemoryRequest,
        memory: &mut (impl aelia_core::ports::memory::MemoryKernel + ?Sized),
        binding: &aelia_domain::MemoryBinding,
        (budget, published): (aelia_domain::MemoryReadBudget, &[aelia_domain::Provenance]),
        timeout: Duration,
        mut now: impl FnMut() -> u64,
    ) -> Result<Vec<aelia_domain::EngineMemoryEvidence>, InvestigationError> {
        let query = &request.query;
        if !budget.is_valid()
            || query.trim().is_empty()
            || query.len() > aelia_domain::ENGINE_MEMORY_MAX_QUERY_BYTES
        {
            return Err(ProviderError::InvalidRequest.into());
        }
        let mut check = self.memory_window(request.attempt, binding, timeout, &mut now)?;
        let result = memory.recall_bounded(binding, query, budget, check()?);
        check()?;
        let evidence = self.filter_attempt_evidence(binding, budget, result?, published)?;
        check()?;
        Ok(evidence)
    }

    pub(crate) fn filter_attempt_evidence(
        &self,
        binding: &aelia_domain::MemoryBinding,
        budget: aelia_domain::MemoryReadBudget,
        items: Vec<aelia_domain::RecalledEvidence>,
        published: &[aelia_domain::Provenance],
    ) -> Result<Vec<aelia_domain::EngineMemoryEvidence>, ProviderError> {
        let mut evidence = Vec::new();
        let mut seen = std::collections::HashSet::new();
        let mut available = budget.max_bytes;
        for item in items.into_iter().take(budget.max_items) {
            let source = item.provenance;
            if item.bank_id != binding.bank
                || item.text.trim().is_empty()
                || published.contains(&source)
            {
                continue;
            }
            let Some(text) = self
                .store
                .current_memory_source_text(binding, &source)
                .map_err(|_| ProviderError::Unavailable)?
            else {
                continue;
            };
            let size = text.len().saturating_add(source.source_id.len());
            if size > available
                || !seen.insert((
                    source.source_id.clone(),
                    source.source_revision,
                    source.deletion_generation,
                ))
            {
                continue;
            }
            available -= size;
            evidence.push(aelia_domain::EngineMemoryEvidence {
                text,
                provenance: source,
            });
        }
        Ok(evidence)
    }

    pub(crate) fn attempt_recall_budget(
        &self,
        attempt: aelia_domain::AttemptRef,
        mut configured: aelia_domain::MemoryReadBudget,
    ) -> aelia_domain::MemoryReadBudget {
        let extended = self
            .store
            .task(attempt.task_id)
            .ok()
            .flatten()
            .filter(|record| record.attempt == attempt.attempt_id && record.fence == attempt.fence)
            .and_then(|record| record.context)
            .is_some_and(|context| {
                !context
                    .grant_refs
                    .iter()
                    .any(|grant| grant == "memory-budget:default")
            });
        if !extended {
            configured.max_recall_tokens = configured
                .max_recall_tokens
                .min(aelia_domain::MemoryReadBudget::RECALL.max_recall_tokens);
        }
        configured
    }

    pub(crate) fn memory_read_deadline(
        &self,
        attempt: AttemptRef,
        binding: &aelia_domain::MemoryBinding,
        now: u64,
    ) -> Result<u64, InvestigationError> {
        let (_, deadline) = self.memory_authority(attempt, binding)?;
        if now >= deadline {
            return Err(InvestigationError::Deadline);
        }
        Ok(deadline)
    }

    pub fn investigate_memory_plan<'a>(
        &self,
        attempt: AttemptRef,
        memory: &mut (impl aelia_core::ports::memory::MemoryKernel + ?Sized),
        binding: &aelia_domain::MemoryBinding,
        plan: InvestigationPlan<'a>,
        mut now: impl FnMut() -> u64,
    ) -> Result<InvestigationReport<'a>, InvestigationError> {
        let mut check = self.memory_window(
            attempt,
            binding,
            Duration::from_millis(plan.max_wall_ms),
            &mut now,
        )?;
        let mut report = aelia_core::investigation::investigate(binding, plan, |query, budget| {
            let timeout = check()?;
            let result = memory.recall_bounded(binding, query, budget, timeout);
            check()?;
            let mut current = Vec::new();
            for item in result?.into_iter().take(budget.max_items) {
                if item.bank_id == binding.bank
                    && self
                        .store
                        .memory_evidence_current(binding, &item.provenance)
                        .map_err(|_| ProviderError::Unavailable)?
                {
                    current.push(item);
                }
            }
            Ok(current)
        })?;
        for item in &mut report.evidence {
            if !self
                .store
                .memory_evidence_current(binding, &item.provenance)
                .map_err(|_| ProviderError::Unavailable)?
            {
                return Err(ProviderError::ProvenanceMissing.into());
            }
            item.provider_id = None;
        }
        check()?;
        Ok(report)
    }

    fn memory_window<'a>(
        &'a self,
        attempt: AttemptRef,
        binding: &'a aelia_domain::MemoryBinding,
        timeout: Duration,
        now: &'a mut impl FnMut() -> u64,
    ) -> Result<impl FnMut() -> Result<Duration, InvestigationError> + 'a, InvestigationError> {
        if timeout.is_zero() {
            return Err(InvestigationError::Deadline);
        }
        let started = Instant::now();
        let mut logical_now = now();
        let (context, task_deadline) = self.memory_authority(attempt, binding)?;
        let wall = timeout.min(Duration::from_millis(context.budget.max_wall_ms));
        let budget_ms = u64::try_from(wall.as_millis()).unwrap_or(u64::MAX);
        let deadline = task_deadline.min(logical_now.saturating_add(budget_ms));
        Ok(move || {
            let (current, current_deadline) = self.memory_authority(attempt, binding)?;
            if current != context || current_deadline != task_deadline {
                return Err(ProviderError::StaleAttempt.into());
            }
            logical_now = logical_now.max(now());
            let remaining = wall
                .saturating_sub(started.elapsed())
                .min(Duration::from_millis(deadline.saturating_sub(logical_now)));
            if remaining.is_zero() {
                return Err(InvestigationError::Deadline);
            }
            Ok(remaining)
        })
    }

    fn memory_eligibility(
        &self,
        attempt: AttemptRef,
        binding: &aelia_domain::MemoryBinding,
        now_ms: u64,
    ) -> Result<aelia_domain::TaskContext, ProviderError> {
        let (context, deadline) = self.memory_authority(attempt, binding)?;
        if now_ms >= deadline {
            return Err(ProviderError::StaleAttempt);
        }
        Ok(context)
    }

    fn memory_authority(
        &self,
        attempt: AttemptRef,
        binding: &aelia_domain::MemoryBinding,
    ) -> Result<(aelia_domain::TaskContext, u64), ProviderError> {
        self.require_ready()
            .map_err(|_| ProviderError::Unavailable)?;
        let record = self
            .store
            .task(attempt.task_id)
            .map_err(|_| ProviderError::Unavailable)?
            .ok_or(ProviderError::StaleAttempt)?;
        if record.state != TaskState::Running
            || record.attempt != attempt.attempt_id
            || record.fence != attempt.fence
        {
            return Err(ProviderError::StaleAttempt);
        }
        let context = record.context.ok_or(ProviderError::ScopeDenied)?;
        if self
            .store
            .identity_revision()
            .map_err(|_| ProviderError::Unavailable)?
            != context.identity_revision
            || self
                .store
                .current_state()
                .map_err(|_| ProviderError::Unavailable)?
                .revision
                != context.state_revision
        {
            return Err(ProviderError::StaleAttempt);
        }
        self.store
            .validate_provider_binding(binding)
            .map_err(|_| ProviderError::ScopeDenied)?;
        if context.scope != binding.conversation
            || !context.grant_refs.contains(&memory_grant(binding))
        {
            return Err(ProviderError::ScopeDenied);
        }
        Ok((context, record.deadline))
    }

    pub fn reflect_memory(
        &self,
        attempt: aelia_domain::AttemptRef,
        memory: &mut impl aelia_core::ports::memory::MemoryKernel,
        binding: &aelia_domain::MemoryBinding,
        query: &str,
        budget: aelia_domain::MemoryReadBudget,
        now: impl Fn() -> u64,
    ) -> Result<aelia_domain::ReflectionProposal, ProviderError> {
        let context = self.memory_eligibility(attempt, binding, now())?;
        let proposal = memory.reflect(binding, query, budget)?;
        if self.memory_eligibility(attempt, binding, now())? != context {
            return Err(ProviderError::StaleAttempt);
        }
        if proposal.bank_revision != binding.revision
            || proposal.evidence.is_empty()
            || proposal.evidence.len() > budget.max_items
            || proposal.text.len() > budget.max_bytes
        {
            return Err(ProviderError::ProvenanceMissing);
        }
        for source in &proposal.evidence {
            if !self
                .store
                .memory_evidence_current(binding, source)
                .map_err(|_| ProviderError::Unavailable)?
            {
                return Err(ProviderError::ProvenanceMissing);
            }
        }
        Ok(proposal)
    }

    pub fn take_tick_turn(&mut self) -> Option<IngestOutcome> {
        self.last_tick_turn.take().map(|(outcome, _)| outcome)
    }

    pub(crate) fn take_presentable_tick_turn(&mut self) -> Option<(LocalTerminal, IngestOutcome)> {
        let (outcome, terminal) = self.last_tick_turn.take()?;
        self.pending_engine
            .is_none()
            .then_some((terminal?, outcome))
    }

    pub(crate) fn pending_terminal(&self) -> Option<LocalTerminal> {
        self.pending_local_reply
            .and_then(|(_, _, terminal)| terminal)
    }

    pub(crate) fn disconnect_terminal(&mut self, terminal: LocalTerminal) {
        self.deferred
            .retain(|entry| entry.terminal != Some(terminal));
        self.working.retain(|entry| entry.session != terminal.0);
        if self
            .pending_attention
            .as_ref()
            .is_some_and(|(_, owner, _)| *owner == terminal)
        {
            self.pending_attention = None;
        }
    }

    /// Ingest one transient text observation.
    pub fn ingest_text(
        &mut self,
        speaker: &str,
        addressed_entity: Option<&str>,
        text: &str,
        now: u64,
        evidence_ref: &str,
    ) -> Result<IngestOutcome, ControllerError> {
        let started = std::time::Instant::now();
        self.ingest_local_text(
            Some(speaker),
            addressed_entity,
            text,
            evidence_ref,
            None,
            || now.saturating_add(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)),
        )
    }

    pub fn attach_local_memory<M>(
        &mut self,
        binding: aelia_domain::MemoryBinding,
        memory: M,
    ) -> Result<(), ControllerError>
    where
        M: aelia_core::ports::memory::MemoryKernel + Send + 'static,
    {
        if binding.conversation.is_some()
            || self.memory.is_some()
            || self.memory_read_binding.is_some()
        {
            return Err(ControllerError::InvalidInput);
        }
        self.store.validate_provider_binding(&binding)?;
        self.memory = Some((binding, Box::new(memory)));
        Ok(())
    }

    pub fn ingest_local_with_memory(
        &mut self,
        speaker: &str,
        text: &str,
        request_id: &str,
        query: &str,
        now: u64,
    ) -> Result<IngestOutcome, ControllerError> {
        if self.memory.is_none() || query.trim().is_empty() || query.len() > 1024 {
            return Err(ControllerError::InvalidInput);
        }
        let entity = self.config.entity.as_str().to_owned();
        let start = std::time::Instant::now();
        self.ingest_local_turn(
            Some(speaker),
            Some(&entity),
            text,
            request_id,
            LocalTurnOptions {
                memory_query: Some(query),
                ..LocalTurnOptions::default()
            },
            || now.saturating_add(start.elapsed().as_millis() as u64),
        )
    }

    pub fn ingest_local_text(
        &mut self,
        speaker: Option<&str>,
        addressed_entity: Option<&str>,
        text: &str,
        request_id: &str,
        deadline: Option<u64>,
        clock: impl FnMut() -> u64,
    ) -> Result<IngestOutcome, ControllerError> {
        self.ingest_local_turn(
            speaker,
            addressed_entity,
            text,
            request_id,
            LocalTurnOptions {
                deadline,
                ..LocalTurnOptions::default()
            },
            clock,
        )
    }

    fn ingest_local_turn(
        &mut self,
        speaker: Option<&str>,
        addressed_entity: Option<&str>,
        text: &str,
        request_id: &str,
        options: LocalTurnOptions<'_>,
        clock: impl FnMut() -> u64,
    ) -> Result<IngestOutcome, ControllerError> {
        let LocalTurnOptions {
            deadline,
            memory_query,
            chat_session,
            terminal,
            decision,
            disclosure,
        } = options;
        self.require_ready()?;
        if speaker.is_some_and(|value| !valid_perception_id(value))
            || addressed_entity.is_some_and(|value| !valid_perception_id(value))
            || !valid_perception_id(request_id)
            || text.trim().is_empty()
            || text.len() > MAX_MESSAGE_BYTES
        {
            return Err(ControllerError::InvalidInput);
        }
        let source_key = format!(
            "{}:{request_id}",
            if memory_query.is_some() {
                "local-memory"
            } else {
                "local"
            }
        );
        if !valid_perception_id(&source_key) {
            return Err(ControllerError::InvalidInput);
        }
        let turn = Turn {
            social: SocialContext {
                speaker: speaker.map(ActorId::new),
                addressed_entity: addressed_entity.map(EntityId::new),
                audience: local_social_audience(disclosure, speaker),
                message: None,
            },
            text: Some(text),
            origin: Origin::External,
            authority: InputAuthority::Local,
            evidence: request_id,
            source_key: Some(&source_key),
            deadline,
            closes_defer: None,
            checkpoint: None,
            memory_query,
            chat_session,
            terminal,
            decision,
            disclosure,
        };
        let result = self.evaluate_turn(turn, clock);
        self.note_failure(&result);
        result
    }

    pub fn ingest(&mut self, event: MessageEvent) -> Result<IngressReceipt, IngressError> {
        let now = event.observed_at;
        self.ingest_at(event, now)
    }

    pub fn ingest_at(
        &mut self,
        event: MessageEvent,
        now_ms: u64,
    ) -> Result<IngressReceipt, IngressError> {
        self.ingest_message(event, now_ms, None)
    }

    pub(crate) fn begin_ingress_prefix(&mut self) -> Result<IngressPrefixSnapshot, IngressError> {
        self.require_ready()?;
        let result = self
            .store
            .check_storage_admission()
            .map_err(ControllerError::from);
        self.note_failure(&result);
        result?;
        self.store
            .begin_ingress_prefix()
            .map_err(IngressError::from)?;
        Ok(IngressPrefixSnapshot {
            deferred: self.deferred.clone(),
            decision: self.last_decision.clone(),
        })
    }

    pub(crate) fn finish_ingress_prefix(
        &mut self,
        snapshot: IngressPrefixSnapshot,
        commit: bool,
    ) -> Result<(), IngressError> {
        let result = self.store.finish_ingress_prefix(commit);
        if !commit || result.is_err() {
            if commit {
                let _ = self.store.finish_ingress_prefix(false);
            }
            self.deferred = snapshot.deferred;
            self.last_decision = snapshot.decision;
        }
        let result = result.map_err(ControllerError::from);
        self.note_failure(&result);
        result.map_err(IngressError::from)
    }

    pub fn ingest_checkpointed(
        &mut self,
        event: MessageEvent,
        now_ms: u64,
        checkpoint: &CheckpointTransition,
    ) -> Result<IngressReceipt, IngressError> {
        self.ingest_message(event, now_ms, Some(checkpoint))
    }

    fn ingest_message(
        &mut self,
        event: MessageEvent,
        now_ms: u64,
        checkpoint: Option<&CheckpointTransition>,
    ) -> Result<IngressReceipt, IngressError> {
        self.require_ready()?;
        if !event.scope.is_valid() {
            return Err(IngressError::Invalid);
        }
        if let Some(checkpoint) = checkpoint {
            let update_id = checkpoint
                .next
                .cursor
                .checked_sub(1)
                .filter(|id| *id > 0)
                .ok_or(IngressError::Invalid)?;
            let source_id = format!("telegram:{}:{update_id}", checkpoint.next.epoch);
            if checkpoint.next.account != (&event.scope).into()
                || checkpoint.next.policy_revision != self.config.perception.revision()
                || event.source_identity.stable_id() != Some(&source_id)
            {
                return Err(IngressError::Invalid);
            }
        } else if event.scope.platform == Platform::TelegramBot
            && event.source_identity.stable_id().is_some()
        {
            return Err(IngressError::Invalid);
        }
        let mut permission = PerceptionPolicy::new(&self.config.perception).authorize(&event.scope);
        if permission == IngressDecision::ObserveAndReply {
            let revoked = self
                .store
                .reply_revoked(&event.scope, self.config.perception.revision())
                .map_err(ControllerError::from);
            self.note_failure(&revoked);
            if revoked?
                || self
                    .store
                    .reply_grant(&event.scope)
                    .map_err(IngressError::from)?
                    .is_some_and(|grant| {
                        !grant.allows(&event.scope, self.config.perception.revision(), now_ms)
                    })
            {
                permission = IngressDecision::ObserveOnly;
            }
        }
        if permission == IngressDecision::Denied {
            return self.checkpoint_terminal(checkpoint, IngressReceipt::IgnoredByPolicy);
        }
        if event.origin == Origin::OwnOutput {
            return self.checkpoint_terminal(checkpoint, IngressReceipt::IgnoredByPolicy);
        }
        if !valid_perception_id(&event.message_id)
            || event
                .source_identity
                .stable_id()
                .is_some_and(|id| !valid_perception_id(id))
            || event
                .actor
                .as_ref()
                .is_some_and(|actor| !valid_perception_id(actor.as_str()))
            || event
                .addressed_entity
                .as_ref()
                .is_some_and(|id| !valid_perception_id(id.as_str()))
            || matches!(&event.reply_to, ReplyReference::Message(id) if !valid_perception_id(id))
            || matches!(&event.mentions, Some(ids) if ids.len() > MAX_MENTIONS || ids.iter().any(|id| !valid_perception_id(id.as_str())))
            || matches!(&event.content, MessageContent::Present(text) if text.len() > MAX_MESSAGE_BYTES)
            || matches!(event.operation, MessageOperation::Delete)
                != matches!(&event.content, MessageContent::NoneForDelete)
            || event.origin != Origin::External
        {
            return Err(IngressError::Invalid);
        }
        if let Some(checkpoint) = checkpoint
            && self
                .store
                .source_checkpoint(&checkpoint.next.account)
                .map_err(IngressError::from)?
                .as_ref()
                == Some(&checkpoint.next)
        {
            return Ok(IngressReceipt::Duplicate);
        }
        let source_key = message_source_key(&event);
        if let Some(key) = &source_key
            && self
                .store
                .participation_for_source(key)
                .map_err(IngressError::from)?
                .is_some()
        {
            return self.checkpoint_terminal(checkpoint, IngressReceipt::Duplicate);
        }
        let social = social_context(&self.config.entity, &event)?;
        let text = match (&event.content, event.operation) {
            (MessageContent::Present(text), MessageOperation::Create) if !text.is_empty() => {
                Some(text.as_str())
            }
            _ => None,
        };
        let turn = Turn {
            social,
            text,
            origin: event.origin,
            authority: InputAuthority::Platform(permission),
            evidence: source_key.as_deref().unwrap_or("message:uncorrelated"),
            source_key: source_key.as_deref(),
            deadline: None,
            closes_defer: None,
            checkpoint,
            memory_query: None,
            chat_session: None,
            terminal: None,
            decision: None,
            disclosure: None,
        };
        let result = self.evaluate_turn(turn, || now_ms);
        self.note_failure(&result);
        result
            .map(|_| IngressReceipt::AcceptedTransient)
            .map_err(Into::into)
    }

    pub fn checkpoint_terminal(
        &mut self,
        checkpoint: Option<&CheckpointTransition>,
        receipt: IngressReceipt,
    ) -> Result<IngressReceipt, IngressError> {
        self.require_ready()?;
        if !matches!(
            receipt,
            IngressReceipt::IgnoredByPolicy | IngressReceipt::Duplicate
        ) {
            return Err(IngressError::Invalid);
        }
        if let Some(checkpoint) = checkpoint {
            if checkpoint.next.policy_revision != self.config.perception.revision() {
                return Err(IngressError::Invalid);
            }
            let result = self
                .store
                .commit_source_checkpoint(checkpoint, receipt)
                .map_err(ControllerError::from);
            self.note_failure(&result);
            result?;
        }
        Ok(receipt)
    }

    fn note_failure<T>(&mut self, result: &Result<T, ControllerError>) {
        if matches!(
            result,
            Err(ControllerError::State(StateKernelError::Unavailable)
                | ControllerError::Store(CommitError::Unavailable))
        ) {
            self.lifecycle.update_health(Availability::default());
        }
    }

    fn evaluate_turn(
        &mut self,
        turn: Turn<'_>,
        mut clock: impl FnMut() -> u64,
    ) -> Result<IngestOutcome, ControllerError> {
        let snapshot = self.store.state_snapshot()?;
        let current = snapshot.state();
        let received_at = clock();
        let now = received_at.max(current.updated_at);
        let deadline = turn
            .deadline
            .unwrap_or_else(|| now.saturating_add(self.config.deadline_ms));
        if let Some(source_key) = turn.source_key
            && let Some(record) = self.store.participation_for_source(source_key)?
        {
            let task = self
                .store
                .task_record_for_decision(&record.decision.decision_id)?;
            if let Some(deadline) = turn.deadline
                && task.as_ref().is_some_and(|task| task.deadline != deadline)
            {
                return Err(ControllerError::Task(TransitionError::Conflict));
            }
            let queued = task
                .as_ref()
                .is_some_and(|task| task.state == TaskState::Queued);
            let mut outcome = turn_outcome(record, task.map(|task| task.id));
            outcome.status = LocalTurnStatus::Duplicate;
            if queued
                && let (InputAuthority::Local, Some(text), Some(task)) =
                    (turn.authority, turn.text, outcome.task_id)
            {
                if self.engine_busy {
                    return Err(CommitError::Busy.into());
                }
                let mut social = turn.social.clone();
                social.speaker = outcome.decision.recipient.clone();
                social.addressed_entity = None;
                self.execute_local(
                    task,
                    (&social, text),
                    LocalTurnOptions {
                        memory_query: turn.memory_query,
                        terminal: turn.terminal,
                        chat_session: turn.chat_session,
                        ..LocalTurnOptions::default()
                    },
                    now,
                    clock,
                    &mut outcome,
                )?;
            }
            return Ok(outcome);
        }

        let identity_revision = self.store.identity_revision()?;
        let own = turn.origin == Origin::OwnOutput
            || (matches!(turn.authority, InputAuthority::Local)
                && turn
                    .social
                    .speaker
                    .as_ref()
                    .is_some_and(|speaker| speaker.as_str() == self.config.entity.as_str()));
        let addressed = !own
            && turn.social.speaker.is_some()
            && turn.social.addressed_entity.as_ref() == Some(&self.config.entity);
        let assessment = turn
            .decision
            .as_ref()
            .and_then(|result| result.as_ref().ok());
        let mut proposal = None;
        if let Some(assessment) = assessment.filter(|_| !own && turn.closes_defer.is_none()) {
            let topic = assessment
                .topic
                .as_ref()
                .map(|(topic, priority)| (topic.as_str(), *priority));
            proposal = assessment
                .affect
                .and_then(|signal| {
                    self.dynamics.apply_semantic_affect(
                        current,
                        topic,
                        signal,
                        turn.evidence.into(),
                        now,
                    )
                })
                .or_else(|| {
                    topic.and_then(|(topic, priority)| {
                        self.dynamics.attend_to_topic(
                            current,
                            topic,
                            priority,
                            turn.evidence.into(),
                            now,
                        )
                    })
                });
        } else if turn.decision.is_none()
            && let Some(text) = turn
                .text
                .filter(|_| !own && turn.social.speaker.is_some() && turn.closes_defer.is_none())
        {
            let input = ObservationInput::new(text, addressed, false)
                .with_evidence(vec![turn.evidence.to_owned()]);
            let observation = self
                .scheduler
                .form_intention(current, &input, now)
                .map_or_else(
                    || self.dynamics.observe(current, &input, now),
                    |(_, proposal)| proposal,
                );
            if changed(current, &observation) {
                proposal = Some(observation);
            }
        }
        let adopted = proposal
            .as_ref()
            .map(|proposal| StateKernel::project(current, proposal, now, &self.config.cognition))
            .transpose()?;
        let adopted = adopted.as_ref().unwrap_or(current);
        let id = self.next_decision_id()?;
        let social =
            self.executive
                .assessed_social_context(&turn.social, &self.config.entity, assessment);
        let mut decision = self.executive.evaluate(
            &Observation {
                social: &social,
                text: turn.text.unwrap_or_default(),
                decision_id: id,
                trigger_refs: vec![turn.evidence.to_owned()],
                evidence_refs: vec![turn.evidence.to_owned()],
                context_ref: None,
            },
            &CognitiveView {
                entity: &self.config.entity,
                state: adopted,
                identity_revision,
                config: &self.config.cognition,
                now,
                quiet_until: self.quiet_until,
                grant_refs: &[],
            },
        );
        if let Some(assessment) = assessment.filter(|_| !own) {
            self.executive.apply_assessment(
                &mut decision,
                &turn.social,
                assessment,
                self.engine_busy || self.semantic_dispatch_pending(now),
                now,
            );
        } else if let Some(Err(error)) = &turn.decision
            && turn.closes_defer.is_none()
        {
            hold(
                &mut decision,
                DecisionOutcome::Observe,
                DecisionReason::ReasoningUnavailable,
                &format!("cds-unavailable:{error:?}"),
            );
        }
        if turn.decision.is_none()
            && decision.outcome == DecisionOutcome::Respond
            && (!self.config.semantic_dialogue
                || matches!(turn.authority, InputAuthority::Platform(_)))
            && turn
                .text
                .is_some_and(|text| text.trim().eq_ignore_ascii_case("hello"))
            && self.config.cognition.match_interest("hello").is_some()
        {
            decision.reason = DecisionReason::LocalGreeting;
            decision.needs_reasoning = false;
            decision
                .rationale_factors
                .push(DecisionFactor::new("local_greeting"));
        }
        if own {
            hold(
                &mut decision,
                DecisionOutcome::Observe,
                DecisionReason::OwnOutput,
                "own_output",
            );
        } else if turn.closes_defer.is_some() && turn.decision.as_ref().is_some_and(Result::is_err)
        {
            hold(
                &mut decision,
                DecisionOutcome::Observe,
                DecisionReason::SemanticReassessmentUnavailable,
                "cds-defer-closed-without-fresh-assessment",
            );
        } else if turn.closes_defer.is_some()
            && assessment.is_some()
            && decision.outcome == DecisionOutcome::Defer
        {
            hold(
                &mut decision,
                DecisionOutcome::Observe,
                DecisionReason::SemanticDefer,
                "cds-defer-still-ineligible-after-reassessment",
            );
        } else if turn.text.is_none() {
            if turn.closes_defer.is_some() {
                hold(
                    &mut decision,
                    DecisionOutcome::Decline,
                    DecisionReason::VolatileInputLost,
                    "volatile_input_lost",
                );
            } else {
                hold(
                    &mut decision,
                    DecisionOutcome::Observe,
                    DecisionReason::ContentUnavailable,
                    "no_new_text",
                );
            }
        } else if matches!(
            decision.outcome,
            DecisionOutcome::Respond | DecisionOutcome::Defer
        ) && let InputAuthority::Platform(mut permission) = turn.authority
        {
            if turn.closes_defer.is_some()
                && let Some(message) = &turn.social.message
                && self
                    .store
                    .reply_revoked(&message.scope, self.config.perception.revision())?
            {
                permission = IngressDecision::ObserveOnly;
            }
            let grant = turn
                .social
                .message
                .as_ref()
                .map(|message| self.store.reply_grant(&message.scope))
                .transpose()?
                .flatten();
            if permission != IngressDecision::ObserveAndReply
                || grant.as_ref().is_some_and(|grant| {
                    !grant.allows(&grant.scope, self.config.perception.revision(), now)
                })
            {
                hold(
                    &mut decision,
                    DecisionOutcome::Observe,
                    DecisionReason::ReplyNotGranted,
                    "reply_not_granted",
                );
            } else if decision.needs_reasoning {
                hold(
                    &mut decision,
                    DecisionOutcome::Decline,
                    DecisionReason::ReasoningUnavailable,
                    "platform_reasoning_disabled",
                );
            } else if decision.outcome == DecisionOutcome::Respond {
                decision.grant_refs.push(format!(
                    "reply-policy:{}",
                    self.config.perception.revision()
                ));
                if let Some(grant) = &grant {
                    decision
                        .grant_refs
                        .push(format!("reply-limit:{}", grant.revision));
                }
                decision.expiry =
                    Some(grant.map_or(deadline, |grant| deadline.min(grant.expires_at)));
            }
        }

        let local_reasoning =
            decision.needs_reasoning && matches!(turn.authority, InputAuthority::Local);
        if local_reasoning && (self.engine_busy || self.semantic_dispatch_pending(now)) {
            return Err(CommitError::Busy.into());
        }
        if matches!(turn.authority, InputAuthority::Platform(_)) {
            let resources = self.store.task_usage(false)?;
            if aelia_core::resource_governor::ResourceGovernor::default().decide(
                resources,
                aelia_core::resource_governor::WorkClass::Observation,
            ) != aelia_core::resource_governor::ResourceDecision::Admit
            {
                return Err(CommitError::Busy.into());
            }
        }
        let eligible_engine = if local_reasoning {
            let availability = self.current_availability();
            self.lifecycle.update_health(availability);
            self.lifecycle.allows(Capability::Reasoning)
        } else {
            false
        };
        let task_deadline = eligible_engine.then_some(deadline);
        let task_budget = eligible_engine.then_some(ExecutionBudget {
            max_output_tokens: self.config.max_output_tokens,
            max_wall_ms: self.config.deadline_ms,
            requires_engine: true,
        });
        if eligible_engine {
            if let Some((binding, _)) = self.memory.as_ref()
                && turn.memory_query.is_some()
            {
                self.store.validate_provider_binding(binding)?;
                decision.grant_refs.push(memory_grant(binding));
            } else if assessment.is_none_or(|signal| signal.retrieval)
                && let Some(binding) = &self.memory_read_binding
            {
                match self.store.validate_provider_binding(binding) {
                    Ok(()) => {
                        decision.grant_refs.push(memory_grant(binding));
                        if assessment.is_some_and(|signal| !signal.deep_reasoning) {
                            decision.grant_refs.push("memory-budget:default".into());
                        }
                    }
                    Err(CommitError::InvalidInput | CommitError::Unavailable) => {}
                    Err(error) => return Err(error.into()),
                }
            }
        }
        if let Some(terminal) = turn.terminal
            && decision.outcome == DecisionOutcome::Respond
            && (eligible_engine || decision.reason == DecisionReason::LocalGreeting)
        {
            decision.expiry = Some(deadline);
            decision.grant_refs.push(terminal.grant_ref());
        }
        if turn.decision.is_some() {
            decision.context_ref = Some(format!(
                "cds-context:{}:{}",
                aelia_core::cognitive_decision::POLICY_REVISION,
                decision.decision_id
            ));
        } else if eligible_engine {
            decision.context_ref = Some(format!(
                "context:{}:{}",
                if self.config.semantic_dialogue {
                    aelia_core::prompt_registry::SOCIAL_DIALOGUE.revision
                } else {
                    aelia_core::prompt_registry::LOCAL_REASONING.revision
                },
                decision.decision_id
            ));
        }
        let commit_now = now;
        let committed = self.store.commit_participation(ParticipationCommit {
            decision: &decision,
            proposal: proposal.as_ref(),
            snapshot: &snapshot,
            cognition: &self.config.cognition,
            now_ms: commit_now,
            source_key: turn.source_key,
            message: turn.social.message.as_ref(),
            policy_revision: turn
                .social
                .message
                .as_ref()
                .map(|_| self.config.perception.revision()),
            closes_defer: turn.closes_defer,
            reviewed_goal: None,
            task_deadline,
            task_budget,
            checkpoint: turn.checkpoint,
        })?;
        self.last_decision = Some(decision.clone());
        self.deferred.retain(|entry| {
            entry.expires_at > now && Some(entry.decision_id.as_str()) != turn.closes_defer
        });
        if let Some(message) = &turn.social.message
            && matches!(
                message.operation,
                MessageOperation::Edit | MessageOperation::Delete
            )
        {
            self.deferred.retain(|entry| {
                entry.social.message.as_ref().is_none_or(|source| {
                    source.scope != message.scope || source.message_id != message.message_id
                })
            });
        }
        if decision.outcome == DecisionOutcome::Defer
            && (turn.decision.is_none()
                || (assessment.is_some() && turn.disclosure.is_some() && turn.terminal.is_some()))
            && let Some(text) = turn.text
        {
            if self.deferred.len() == MAX_DEFERRED_TEXTS {
                self.deferred.pop_front();
            }
            self.deferred.push_back(DeferredText {
                decision_id: decision.decision_id.clone(),
                expires_at: if assessment.is_some() {
                    deadline.min(now.saturating_add(DEFERRED_TEXT_TTL_MS))
                } else {
                    now.saturating_add(DEFERRED_TEXT_TTL_MS)
                },
                social: turn.social.clone(),
                text: text.into(),
                authority: turn.authority,
                memory_query: turn.memory_query.map(str::to_owned),
                chat_session: turn.chat_session,
                terminal: turn.terminal,
                disclosure: turn.disclosure.cloned(),
                identity_revision,
            });
        }
        let greeting = matches!(turn.authority, InputAuthority::Local)
            && decision.reason == DecisionReason::LocalGreeting;
        let record = ParticipationRecord {
            sequence: committed.sequence,
            decision,
            message: None,
        };
        let mut outcome = turn_outcome(record, committed.task);
        if greeting {
            if let Some(terminal) = turn.terminal {
                let intent = self.prepare_local_presentation(
                    LocalPresentationDraft {
                        decision_id: &outcome.decision.decision_id,
                        terminal,
                        text: "Hello.",
                        engine: None,
                    },
                    commit_now,
                )?;
                outcome.presentation = Some(intent);
            }
            outcome.status = LocalTurnStatus::LocalReply;
            outcome.local_output = Some("Hello.".to_owned());
        } else if let Some(Err(error)) = &turn.decision {
            outcome.status = LocalTurnStatus::Degraded;
            outcome.engine_error = Some(format!(
                "Cognitive decision unavailable ({error:?}); no semantic decision was adopted."
            ));
        } else if local_reasoning && !eligible_engine {
            outcome.status = LocalTurnStatus::Degraded;
            outcome.engine_error =
                Some("Reasoning is unavailable: no verified engine is active.".into());
        }
        let execution = if let (Some(task), Some(text)) = (committed.task, turn.text) {
            self.execute_local(
                task,
                (&turn.social, text),
                LocalTurnOptions {
                    memory_query: turn.memory_query,
                    chat_session: turn.chat_session,
                    terminal: turn.terminal,
                    ..LocalTurnOptions::default()
                },
                commit_now,
                clock,
                &mut outcome,
            )
        } else {
            Ok(())
        };
        if let (Some(session), Some(text)) = (turn.chat_session, turn.text) {
            if !own && turn.closes_defer.is_none() {
                self.remember_working(WorkingItem {
                    session,
                    observed_at: commit_now,
                    sequence: outcome.sequence,
                    input: true,
                    disclosure: turn.disclosure.cloned(),
                    speaker: turn.social.speaker,
                    addressed: turn
                        .social
                        .addressed_entity
                        .map(|entity| entity.as_str().to_owned()),
                    text: text.into(),
                });
            }
            if execution.is_ok()
                && greeting
                && turn.terminal.is_none()
                && let (Some(text), Some(recipient)) =
                    (&outcome.local_output, &outcome.decision.recipient)
            {
                self.remember_working_reply(session, commit_now, outcome.sequence, recipient, text);
            }
        }
        execution?;
        Ok(outcome)
    }

    fn remember_working(&mut self, entry: WorkingItem) {
        self.expire_working(entry.observed_at);
        let size = entry.size();
        if size > MAX_WORKING_BYTES {
            return;
        }
        let mut bytes: usize = self.working.iter().map(WorkingItem::size).sum();
        while bytes + size > MAX_WORKING_BYTES {
            bytes -= self
                .working
                .pop_front()
                .expect("bounded working context")
                .size();
        }
        self.working.push_back(entry);
    }

    fn expire_working(&mut self, now: u64) {
        self.working
            .retain(|entry| now < entry.observed_at.saturating_add(WORKING_CONTEXT_TTL_MS));
    }

    fn remember_working_reply(
        &mut self,
        session: u64,
        now: u64,
        sequence: u64,
        recipient: &ActorId,
        text: &str,
    ) {
        self.remember_working(WorkingItem {
            session,
            observed_at: now,
            sequence,
            input: false,
            disclosure: None,
            speaker: Some(ActorId::new(self.config.entity.as_str())),
            addressed: Some(recipient.as_str().to_owned()),
            text: text.into(),
        });
    }

    fn prepare_local_presentation(
        &mut self,
        draft: LocalPresentationDraft<'_>,
        now: u64,
    ) -> Result<LocalPresentationIntent, ControllerError> {
        let result = ActionGateway::new(&mut self.store, &self.config.perception)
            .prepare_local(draft, now)
            .map_err(ControllerError::from);
        self.note_failure(&result);
        result
    }

    pub(crate) fn claim_local_presentation(
        &mut self,
        id: DeliveryId,
        terminal: LocalTerminal,
        text: String,
        now: u64,
    ) -> Result<LocalDispatchClaim, ControllerError> {
        self.require_ready()?;
        let attention = self
            .pending_attention
            .as_ref()
            .filter(|(delivery, owner, _)| *delivery == id && *owner == terminal)
            .map(|(_, _, proposal)| proposal);
        let result = ActionGateway::new(&mut self.store, &self.config.perception)
            .claim_local_with_attention(
                id,
                terminal,
                text,
                now,
                attention.map(|p| (p, &self.config.cognition)),
            )
            .map_err(ControllerError::from);
        if attention.is_some() && result.is_ok() {
            self.pending_attention = None;
        }
        self.note_failure(&result);
        result
    }

    pub(crate) fn abandon_local_presentation(
        &mut self,
        id: DeliveryId,
        terminal: LocalTerminal,
        now: u64,
    ) -> Result<(), ControllerError> {
        if self
            .pending_attention
            .as_ref()
            .is_some_and(|(delivery, owner, _)| *delivery == id && *owner == terminal)
        {
            self.pending_attention = None;
        }
        let result = ActionGateway::new(&mut self.store, &self.config.perception)
            .abandon_local(id, terminal, now)
            .map_err(ControllerError::from);
        self.note_failure(&result);
        result
    }

    pub(crate) fn record_local_render(
        &mut self,
        completion: LocalRenderCompletion,
        chat_session: Option<u64>,
        now: u64,
    ) -> Result<Option<LocalPresentationReceipt>, ControllerError> {
        let working = chat_session
            .filter(|session| *session == completion.intent().target.terminal.0)
            .zip(completion.text())
            .filter(|(_, text)| text.len() <= MAX_WORKING_BYTES)
            .map(|(session, text)| {
                (
                    session,
                    completion.intent().target.recipient.clone(),
                    text.to_owned(),
                )
            });
        let result = ActionGateway::new(&mut self.store, &self.config.perception)
            .record_local_render(completion, now)
            .map_err(ControllerError::from);
        self.note_failure(&result);
        if let (Ok(Some(receipt)), Some((session, recipient, text))) = (&result, working) {
            self.remember_working_reply(session, now, receipt.sequence, &recipient, &text);
        }
        result
    }

    fn execute_local(
        &mut self,
        task: TaskId,
        (social, text): (&SocialContext, &str),
        options: LocalTurnOptions<'_>,
        now: u64,
        mut clock: impl FnMut() -> u64,
        outcome: &mut IngestOutcome,
    ) -> Result<(), ControllerError> {
        use aelia_core::context::{ContextBuilder, Scope, WorkingContextItem};
        let LocalTurnOptions {
            memory_query,
            chat_session,
            ..
        } = options;
        let record = self
            .store
            .task_record_for_decision(&outcome.decision.decision_id)?
            .filter(|record| record.id == task)
            .ok_or(CommitError::Unavailable)?;
        let context = record.context.ok_or(CommitError::Unavailable)?;
        let identity = self
            .store
            .identity_projection()
            .map_err(|_| CommitError::Unavailable)?;
        if identity.revision != context.identity_revision
            || self.store.current_state()?.revision != context.state_revision
        {
            self.store.task_command(TaskCommand::Cancel { task })?;
            return Err(ControllerError::Task(TransitionError::StaleAttempt));
        }
        if !self.current_availability().engine {
            self.store.task_command(TaskCommand::Cancel { task })?;
            outcome.status = LocalTurnStatus::Degraded;
            outcome.engine_error =
                Some("Reasoning is unavailable: no verified engine is active.".into());
            return Ok(());
        }
        let mut evidence = Vec::new();
        let mut scope = Scope::new(self.config.entity.as_str(), "local");
        let TaskOutcome::Claimed(attempt) =
            self.store.task_command(TaskCommand::Claim { task, now })?
        else {
            return Err(CommitError::Unavailable.into());
        };
        if let Some(query) = memory_query {
            let Some((binding, mut memory)) = self.memory.take() else {
                self.settle_cognition(
                    outcome,
                    attempt,
                    (AttemptResult::Failed, None),
                    now,
                    None,
                    None,
                )?;
                return Err(ControllerError::InvalidInput);
            };
            scope = Scope::new(self.config.entity.as_str(), &binding.bank);
            let budget = aelia_domain::MemoryReadBudget {
                max_bytes: self.config.context_bytes / 2,
                ..aelia_domain::MemoryReadBudget::RECALL
            };
            let result =
                self.investigate_memory(attempt, memory.as_mut(), &binding, query, budget, || {
                    clock().max(now)
                });
            self.memory = Some((binding, memory));
            match result {
                Ok(matches) if !matches.is_empty() => {
                    evidence = matches;
                }
                _ => {
                    self.settle_cognition(
                        outcome,
                        attempt,
                        (AttemptResult::Failed, None),
                        clock().max(now),
                        None,
                        None,
                    )?;
                    outcome.status = LocalTurnStatus::Degraded;
                    outcome.engine_error = Some("Required scoped memory was unavailable.".into());
                    return Ok(());
                }
            }
        }
        let identity_text = identity.render();
        let base_rules = aelia_core::prompt_registry::LOCAL_REASONING.rules;
        let decision_backed = context
            .context_ref
            .as_deref()
            .is_some_and(|id| id.starts_with("cds-context:"));
        let rules = if decision_backed {
            let guidance = if outcome
                .decision
                .rationale_factors
                .iter()
                .any(|factor| factor.as_str() == "cds-deep-reasoning:true")
            {
                "Analyze the substantive problem and check the answer before drafting."
            } else {
                "Use a direct conversational draft; do not re-evaluate participation."
            };
            format!(
                "{base_rules}\nExecutive has already admitted this reply. Write the reply draft as plain text in the current speaker's language, without social classification or protocol fields. {guidance}"
            )
        } else if self.config.semantic_dialogue {
            let state = self.store.current_state()?;
            let goal_due = self.store.next_goal_review(now)?.is_some();
            let focus_salience = state
                .attention
                .focus_topic
                .as_deref()
                .map(|topic| state.attention.salience_of(topic))
                .unwrap_or(0.0);
            let topics: Vec<_> = state
                .attention
                .salience
                .iter()
                .filter(|(name, _)| valid_semantic_topic(name))
                .take(aelia_core::cognition::MAX_SEMANTIC_TOPICS)
                .map(|(name, strength)| format!("{name}:{strength:.2}"))
                .collect();
            let focus = state
                .attention
                .focus_topic
                .as_deref()
                .filter(|name| valid_semantic_topic(name))
                .unwrap_or("none");
            format!(
                "{base_rules}\n{}\nAdopted state: valence={:.2}; arousal={:.2}; focus={focus}; focus_salience={focus_salience:.2}; goal_review_due={goal_due}; tracked_topics={}.\nFor exact echo requests the JSON reply field must contain only the requested text. Attention is a hint for continuity, not a reason to ignore a new subject.",
                aelia_core::prompt_registry::SOCIAL_DIALOGUE.rules,
                state.affect.valence,
                state.affect.arousal,
                topics.join(", ")
            )
        } else {
            base_rules.to_owned()
        };
        let builder = ContextBuilder::new(&rules, &identity_text, identity.revision);
        self.expire_working(now);
        let working: Vec<_> = self
            .working
            .iter()
            .filter(|item| Some(item.session) == chat_session && item.sequence < outcome.sequence)
            .map(|item| WorkingContextItem {
                sequence: item.sequence,
                input: item.input,
                speaker: item.speaker.as_ref().map(ActorId::as_str),
                addressed: item.addressed.as_deref(),
                text: &item.text,
            })
            .collect();
        let prompt = builder
            .build(&scope, &evidence, self.config.context_bytes)
            .and_then(|manifest| {
                if memory_query.is_some() && manifest.evidence().is_empty() {
                    return Err(aelia_core::context::ContextError::RequestBudgetExceeded);
                }
                manifest.render_local_with_working(
                    context.identity_revision,
                    (social.speaker.as_ref(), social.addressed_entity.as_ref()),
                    text,
                    &working,
                    self.config.context_bytes,
                )
            });
        let (system_prompt, prompt) = match prompt {
            Ok(prompt) => prompt,
            Err(_) => {
                self.settle_cognition(
                    outcome,
                    attempt,
                    (AttemptResult::Failed, None),
                    now,
                    None,
                    None,
                )?;
                return Err(ControllerError::Task(TransitionError::InvalidBudget));
            }
        };
        let send_at = if memory_query.is_some() {
            clock().max(now)
        } else {
            now
        };
        if send_at >= record.deadline {
            self.settle_cognition(
                outcome,
                attempt,
                (AttemptResult::Failed, None),
                send_at,
                None,
                None,
            )?;
            return Err(ControllerError::Task(TransitionError::DeadlineExpired));
        }
        let mut request = EngineRequest {
            attempt,
            entity: self.config.entity.clone(),
            session_id: String::new(),
            system_prompt: Some(system_prompt),
            prompt,
            context_ref: context.context_ref.ok_or(CommitError::Unavailable)?,
            identity_revision: context.identity_revision,
            state_revision: context.state_revision,
            deadline_unix_ms: record.deadline,
            max_output_tokens: context.budget.max_output_tokens,
        };
        let Some(engine) = self.engine.as_mut() else {
            if self.pending_engine.is_some() {
                self.settle_cognition(
                    outcome,
                    attempt,
                    (AttemptResult::Failed, None),
                    send_at,
                    None,
                    None,
                )?;
                return Err(CommitError::Busy.into());
            }
            let affect_input = (!decision_backed
                && self.config.semantic_dialogue
                && text.len() <= crate::affect::MAX_OBSERVATION_BYTES)
                .then(|| text.to_owned());
            self.pending_engine = Some((request, outcome.clone(), affect_input));
            self.pending_local_reply = Some((attempt, chat_session, options.terminal));
            return Ok(());
        };
        self.pending_local_reply = Some((attempt, chat_session, options.terminal));
        let (output, latency) = execute_engine(engine, &mut request, None);
        self.finish_cognition(attempt, output, latency, clock().max(send_at), outcome)
    }

    pub(crate) fn finish_cognition(
        &mut self,
        attempt: AttemptRef,
        output: Result<EngineResult, ProviderError>,
        call_latency_us: Option<u64>,
        finished: u64,
        outcome: &mut IngestOutcome,
    ) -> Result<(), ControllerError> {
        self.finish_cognition_with_affect(
            attempt,
            output,
            (call_latency_us, None),
            finished,
            outcome,
        )
    }

    pub(crate) fn finish_cognition_with_affect(
        &mut self,
        attempt: AttemptRef,
        output: Result<EngineResult, ProviderError>,
        (call_latency_us, affect): (Option<u64>, Option<aelia_domain::AffectSignal>),
        finished: u64,
        outcome: &mut IngestOutcome,
    ) -> Result<(), ControllerError> {
        let (chat_session, terminal) = self
            .pending_local_reply
            .filter(|(pending, _, _)| *pending == attempt)
            .map(|(_, session, terminal)| {
                self.pending_local_reply = None;
                (session, terminal)
            })
            .unwrap_or_default();
        use LocalTurnStatus::{Degraded, EngineNoOutput, EngineReply, Failed, Uncertain};
        if let Ok(EngineResult::Completed {
            attempt: current, ..
        }) = &output
            && *current == attempt
            && let Some(record) = self.store.task(attempt.task_id)?
            && record.state == TaskState::Running
            && record.attempt == attempt.attempt_id
            && record.fence == attempt.fence
            && finished < record.deadline
            && (!self.admits_observation()
                || self.store.identity_revision()? != outcome.decision.identity_revision
                || self.store.current_state()?.revision != outcome.decision.state_revision)
        {
            self.cancel_cognition(attempt.task_id)?;
            return Err(ControllerError::Task(TransitionError::StaleAttempt));
        }
        use EngineAttemptDiagnostic as Diagnostic;
        let mut diagnostic = None;
        let mut failure_code = None;
        let mut pending_attention = None;
        let (result, status, text, usage) = match output {
            Ok(EngineResult::Completed {
                attempt: current,
                text,
                usage_tokens,
                ..
            }) if current == attempt && text.len() <= self.config.context_bytes => {
                let text = if self.config.semantic_dialogue
                    && !outcome
                        .decision
                        .context_ref
                        .as_deref()
                        .is_some_and(|id| id.starts_with("cds-context:"))
                {
                    let proposal = social_proposal(&text).and_then(|(meaning, reply, topic)| {
                        self.executive
                            .resolve_social(&outcome.decision, meaning)
                            .map(|decision| (decision, reply, topic))
                    });
                    let Some((decision, reply, topic)) = proposal else {
                        self.settle_cognition(
                            outcome,
                            attempt,
                            (
                                AttemptResult::Failed,
                                Some(Diagnostic::InvalidSocialProposal),
                            ),
                            finished,
                            usage_tokens,
                            call_latency_us,
                        )?;
                        outcome.status = Failed;
                        outcome.engine_error = Some("Reasoning returned an invalid social proposal; no reply was delivered.".into());
                        return Ok(());
                    };
                    let attention = if (topic.is_some() || affect.is_some())
                        && decision.outcome != DecisionOutcome::Decline
                        && let Some(task) = self.store.task(attempt.task_id)?
                        && task.state == TaskState::Running
                        && task.attempt == attempt.attempt_id
                        && task.fence == attempt.fence
                        && finished < task.deadline
                    {
                        let current = self.store.current_state()?;
                        let topic = topic
                            .as_ref()
                            .map(|topic| (topic.label.as_str(), topic.priority));
                        affect
                            .and_then(|signal| {
                                self.dynamics.apply_semantic_affect(
                                    &current,
                                    topic,
                                    signal,
                                    decision.decision_id.clone(),
                                    finished,
                                )
                            })
                            .or_else(|| {
                                topic.and_then(|(label, priority)| {
                                    self.dynamics.attend_to_topic(
                                        &current,
                                        label,
                                        priority,
                                        decision.decision_id.clone(),
                                        finished,
                                    )
                                })
                            })
                            .map(|mut proposal| {
                                proposal.expires_at = Some(task.deadline);
                                proposal
                            })
                    } else {
                        None
                    };
                    if reply.is_none() {
                        let record = self.store.settle_social_silence(
                            attempt,
                            finished,
                            usage_tokens,
                            &decision,
                            attention.as_ref().map(|p| (p, &self.config.cognition)),
                        )?;
                        outcome.state_revision = self.store.current_state()?.revision;
                        self.last_decision = Some(record.decision.clone());
                        outcome.sequence = record.sequence;
                        outcome.decision = record.decision;
                        outcome.status = EngineNoOutput;
                        outcome.engine_attempt = Some(SettledEngineAttempt {
                            attempt_id: attempt.attempt_id,
                            fence: attempt.fence,
                            usage_tokens,
                            call_latency_us,
                        });
                        return Ok(());
                    }
                    pending_attention = attention;
                    reply
                } else {
                    (!text.trim().is_empty()).then_some(text)
                };
                let status = if text.is_some() {
                    EngineReply
                } else {
                    EngineNoOutput
                };
                (AttemptResult::LocalComplete, status, text, usage_tokens)
            }
            Ok(EngineResult::Rejected {
                attempt: current, ..
            }) if current == attempt => {
                diagnostic = Some(Diagnostic::Rejected);
                (AttemptResult::Failed, Failed, None, None)
            }
            Ok(EngineResult::TerminalFailure {
                attempt: current,
                failure,
                usage_tokens,
            }) if current == attempt => {
                failure_code = Some(failure.as_str());
                diagnostic = Some(Diagnostic::Terminal(failure));
                match failure {
                    EngineFailure::Cancelled => (
                        AttemptResult::Uncertain,
                        LocalTurnStatus::Fenced,
                        None,
                        usage_tokens,
                    ),
                    EngineFailure::TimedOut => (
                        AttemptResult::Failed,
                        LocalTurnStatus::Timeout,
                        None,
                        usage_tokens,
                    ),
                    _ => (AttemptResult::Failed, Failed, None, usage_tokens),
                }
            }
            Err(ProviderError::InvalidRequest) => {
                diagnostic = Some(Diagnostic::InvalidRequest);
                (AttemptResult::Failed, Failed, None, None)
            }
            Err(ProviderError::Disabled) => {
                diagnostic = Some(Diagnostic::Disabled);
                (AttemptResult::Failed, Degraded, None, None)
            }
            _ => {
                diagnostic = Some(Diagnostic::Uncertain);
                (AttemptResult::Uncertain, Uncertain, None, None)
            }
        };
        if let (Some(terminal), Some(text)) = (terminal, &text) {
            let intent = self.prepare_local_presentation(
                LocalPresentationDraft {
                    decision_id: &outcome.decision.decision_id,
                    terminal,
                    text,
                    engine: Some((attempt, usage)),
                },
                finished,
            );
            let intent = match intent {
                Ok(intent) => intent,
                Err(error) => {
                    self.settle_cognition(
                        outcome,
                        attempt,
                        (AttemptResult::Failed, Some(Diagnostic::PresentationRefused)),
                        finished,
                        usage,
                        call_latency_us,
                    )?;
                    return Err(error);
                }
            };
            if let Some(proposal) = pending_attention {
                self.pending_attention = Some((intent.delivery_id, terminal, proposal));
            }
            outcome.presentation = Some(intent);
            outcome.engine_attempt = Some(SettledEngineAttempt {
                attempt_id: attempt.attempt_id,
                fence: attempt.fence,
                usage_tokens: usage,
                call_latency_us,
            });
        } else {
            self.settle_cognition(
                outcome,
                attempt,
                (result, diagnostic),
                finished,
                usage,
                call_latency_us,
            )?;
        }
        outcome.status = status;
        outcome.local_output = text;
        if terminal.is_none()
            && let (Some(session), Some(text), Some(recipient)) = (
                chat_session,
                &outcome.local_output,
                &outcome.decision.recipient,
            )
        {
            self.remember_working_reply(session, finished, outcome.sequence, recipient, text);
        }
        if result != AttemptResult::LocalComplete {
            outcome.engine_error = Some(
                failure_code
                    .unwrap_or("Reasoning did not complete for the active attempt.")
                    .into(),
            );
        }
        Ok(())
    }

    fn settle_cognition(
        &mut self,
        outcome: &mut IngestOutcome,
        attempt: AttemptRef,
        (result, diagnostic): (AttemptResult, Option<EngineAttemptDiagnostic>),
        finished: u64,
        usage_tokens: Option<u64>,
        call_latency_us: Option<u64>,
    ) -> Result<(), ControllerError> {
        let settlement = self
            .store
            .settle_engine_attempt(attempt, result, finished, usage_tokens, diagnostic)
            .map_err(ControllerError::from);
        self.note_failure(&settlement);
        settlement?;
        outcome.engine_attempt = Some(SettledEngineAttempt {
            attempt_id: attempt.attempt_id,
            fence: attempt.fence,
            usage_tokens,
            call_latency_us,
        });
        Ok(())
    }

    fn next_decision_id(&self) -> Result<String, ControllerError> {
        let sequence = self
            .store
            .head()?
            .sequence
            .checked_add(1)
            .ok_or(CommitError::Unavailable)?;
        Ok(format!("decision:{sequence}"))
    }

    pub fn tick(&mut self, now_ms: u64) -> TickOutcome {
        self.tick_with_decision_pending(now_ms, false)
    }

    pub(crate) fn tick_with_decision_pending(&mut self, now_ms: u64, pending: bool) -> TickOutcome {
        self.last_tick_turn = None;
        if !self.admits_observation() && self.lifecycle.state() != LifecycleState::Paused {
            return TickOutcome::Degraded;
        }
        let deadlines = self
            .store
            .expire_local_presentations(now_ms)
            .map_err(ControllerError::from)
            .and_then(|_| {
                self.store
                    .expire_tasks(now_ms)
                    .map_err(ControllerError::from)
            })
            .and_then(|_| {
                self.store
                    .expire_goals(now_ms)
                    .map_err(|error| ControllerError::Store(error.into()))
            });
        self.note_failure(&deadlines);
        if deadlines.is_err() || self.lifecycle.state() == LifecycleState::Paused {
            return TickOutcome::Degraded;
        }
        let result = self
            .store
            .maintain_storage()
            .map_err(ControllerError::from)
            .and_then(|_| {
                if pending {
                    self.expire_working(now_ms);
                    Ok(TickOutcome::Idle)
                } else {
                    self.tick_inner(now_ms)
                }
            });
        self.note_failure(&result);
        result.unwrap_or(TickOutcome::Degraded)
    }

    fn semantic_dispatch_pending(&self, now: u64) -> bool {
        self.pending_attention
            .as_ref()
            .is_some_and(|(_, _, proposal)| {
                proposal.expires_at.is_some_and(|deadline| now < deadline)
            })
    }

    fn tick_inner(&mut self, now_ms: u64) -> Result<TickOutcome, ControllerError> {
        if self.engine_busy
            || self.pending_engine.is_some()
            || self.semantic_dispatch_pending(now_ms)
        {
            return Ok(TickOutcome::Idle);
        }
        let current = self.store.current_state()?;
        let now = now_ms.max(current.updated_at);
        let proposal = self.dynamics.decay(&current, now);
        let decayed = changed(&current, &proposal);
        if decayed {
            StateKernel::new(&mut self.store, self.config.cognition.clone())
                .apply(proposal, now)?;
        }
        self.expire_working(now);
        self.deferred.retain(|entry| entry.expires_at > now);
        if let Some(pending) = self.store.next_defer()?
            && pending.decision.revisit_at.is_some_and(|due| now >= due)
        {
            let id = &pending.decision.decision_id;
            let entry = self.deferred.iter().find(|entry| &entry.decision_id == id);
            let contents = entry.map(|entry| {
                (
                    entry.social.clone(),
                    entry.text.clone(),
                    entry.authority,
                    entry.memory_query.clone(),
                    entry.chat_session,
                    entry.terminal,
                )
            });
            let (social, text, authority, memory_query, chat_session, terminal) = match contents {
                Some((social, text, authority, query, session, terminal)) => {
                    (social, Some(text), authority, query, session, terminal)
                }
                None => (
                    SocialContext {
                        speaker: None,
                        addressed_entity: None,
                        audience: pending.decision.audience,
                        message: pending.message,
                    },
                    None,
                    InputAuthority::Local,
                    None,
                    None,
                    None,
                ),
            };
            let turn = Turn {
                social,
                text: text.as_deref(),
                origin: Origin::External,
                authority,
                evidence: id,
                source_key: None,
                deadline: None,
                closes_defer: Some(id),
                checkpoint: None,
                memory_query: memory_query.as_deref(),
                chat_session,
                terminal,
                decision: pending
                    .decision
                    .context_ref
                    .as_deref()
                    .filter(|context| context.starts_with("cds-context:"))
                    .map(|_| Err(aelia_domain::InferenceFailureKind::Cancelled)),
                disclosure: None,
            };
            let started = std::time::Instant::now();
            let outcome = self.evaluate_turn(turn, || {
                now.saturating_add(started.elapsed().as_millis() as u64)
            })?;
            let disposition = if outcome.decision.outcome == DecisionOutcome::Respond {
                TickOutcome::Responded
            } else {
                TickOutcome::Deferred
            };
            self.last_tick_turn = Some((outcome, terminal));
            return Ok(disposition);
        }
        let governor = aelia_core::resource_governor::ResourceGovernor::default();
        let review_budget = ExecutionBudget {
            max_output_tokens: 0,
            max_wall_ms: 1,
            requires_engine: false,
        };
        if let Some(goal) = self.store.next_goal_review(now)?
            && governor.decide(
                self.store.task_usage(false)?,
                aelia_core::resource_governor::WorkClass::Background(review_budget),
            ) == aelia_core::resource_governor::ResourceDecision::Admit
        {
            let snapshot = self.store.state_snapshot()?;
            let current = snapshot.state();
            if let Some((candidate, proposal)) =
                self.scheduler.review_pending_goals(current, &goal, now)
            {
                let mut decision = ParticipationDecision::new(
                    DecisionOutcome::Act,
                    DecisionReason::PendingGoals,
                    None,
                    Audience::Unknown,
                    false,
                    None,
                );
                decision.decision_id = self.next_decision_id()?;
                decision.trigger_refs = candidate.evidence_refs.clone();
                decision.evidence_refs = candidate.evidence_refs;
                decision.rationale_factors = vec![DecisionFactor::new(candidate.reason)];
                decision.expiry = Some(candidate.expires_at);
                decision.state_revision = current
                    .revision
                    .checked_add(1)
                    .ok_or(CommitError::Unavailable)?;
                decision.identity_revision = self.store.identity_revision()?;
                self.store.commit_participation(ParticipationCommit {
                    decision: &decision,
                    proposal: Some(&proposal),
                    snapshot: &snapshot,
                    cognition: &self.config.cognition,
                    now_ms: now,
                    source_key: None,
                    message: None,
                    policy_revision: None,
                    closes_defer: None,
                    reviewed_goal: Some(&goal),
                    task_deadline: None,
                    task_budget: None,
                    checkpoint: None,
                })?;
                self.last_decision = Some(decision);
                return Ok(TickOutcome::Acted);
            }
        }
        Ok(if decayed {
            TickOutcome::Observed
        } else {
            TickOutcome::Idle
        })
    }

    pub fn revoke_reply(&mut self, scope: &ConversationScope) -> Result<usize, DeliveryError> {
        let result = self
            .store
            .revoke_reply(scope, self.config.perception.revision());
        if matches!(result, Err(DeliveryError::Store(CommitError::Unavailable))) {
            self.lifecycle.update_health(Availability::default());
        }
        result
    }

    pub(crate) fn claim_greeting(
        &mut self,
        record: &ParticipationRecord,
        now: u64,
    ) -> Result<(DispatchClaim, &'static str), DeliveryError> {
        self.require_ready().map_err(|_| DeliveryError::Denied)?;
        let message = record.message.as_ref().ok_or(DeliveryError::Denied)?;
        let target = target_for(&record.decision, message)?;
        let mut gateway = ActionGateway::new(&mut self.store, &self.config.perception);
        let intent = gateway.prepare(&record.decision.decision_id, &target, now)?;
        match gateway.claim(intent.delivery_id, now) {
            Ok(claim) => Ok((claim, "Hello.")),
            Err(error) => {
                if !matches!(error, DeliveryError::NotPending)
                    && let Err(DeliveryError::Store(CommitError::Unavailable)) =
                        gateway.abandon_pending(intent.delivery_id)
                {
                    self.lifecycle.update_health(Availability::default());
                }
                if matches!(error, DeliveryError::Store(CommitError::Unavailable)) {
                    self.lifecycle.update_health(Availability::default());
                }
                Err(error)
            }
        }
    }

    pub(crate) fn settle_delivery(
        &mut self,
        claim: &DispatchClaim,
        receipt: PlatformReceipt,
        now: u64,
    ) -> Result<(), DeliveryError> {
        let result = ActionGateway::new(&mut self.store, &self.config.perception)
            .record_receipt(claim, receipt, now);
        if matches!(result, Err(DeliveryError::Store(CommitError::Unavailable))) {
            self.lifecycle.update_health(Availability::default());
        }
        result
    }

    pub fn cancel_cognition(&mut self, task: TaskId) -> Result<TaskState, ControllerError> {
        let current = self
            .store
            .task(task)?
            .ok_or(ControllerError::Task(TransitionError::UnknownTask))?;
        if current.state != TaskState::Running
            || current
                .context
                .as_ref()
                .is_none_or(|context| !context.budget.requires_engine)
        {
            let TaskOutcome::Transition(state) =
                self.store.task_command(TaskCommand::Cancel { task })?
            else {
                return Err(CommitError::Unavailable.into());
            };
            return Ok(state);
        }
        let previously_running = aelia_domain::AttemptRef {
            task_id: task,
            attempt_id: current.attempt,
            fence: current.fence,
        };
        self.store.task_command(TaskCommand::BeginCancel { task })?;
        let settled = match self
            .engine
            .as_mut()
            .map(|engine| engine.cancel(previously_running))
        {
            Some(Ok(EngineCancelStatus::Cancelled)) => TaskCommand::FinishCancel { task },
            _ => TaskCommand::InterruptCancellation { task },
        };
        let TaskOutcome::Transition(state) = self.store.task_command(settled)? else {
            return Err(CommitError::Unavailable.into());
        };
        Ok(state)
    }

    pub fn local_task_command(
        &mut self,
        command: TaskCommand,
    ) -> Result<TaskOutcome, ControllerError> {
        match &command {
            TaskCommand::Admit { .. }
            | TaskCommand::AdmitBounded { .. }
            | TaskCommand::Claim { .. } => self.require_ready()?,
            TaskCommand::Recover { .. } => return Err(ControllerError::InvalidInput),
            _ => {}
        }
        let result = self
            .store
            .task_command(command)
            .map_err(ControllerError::from);
        self.note_failure(&result);
        result
    }

    /// Access the owned store (e.g. for status/head inspection in tests).
    pub fn store(&self) -> &SqliteStore {
        &self.store
    }

    pub fn into_store(self) -> SqliteStore {
        self.store
    }
}

pub struct TaskMemorySink<E: EnginePort, M> {
    controller: Controller<E>,
    memory: M,
    binding: aelia_domain::MemoryBinding,
    attempt: AttemptRef,
    session_id: String,
    clock: Box<dyn Fn() -> u64 + Send>,
    budget: AttemptMemoryBudget,
}

impl<E: EnginePort, M: aelia_core::ports::memory::MemoryKernel> TaskMemorySink<E, M> {
    pub fn new(
        controller: Controller<E>,
        memory: M,
        binding: aelia_domain::MemoryBinding,
        request: &EngineRequest,
        budget: aelia_domain::MemoryReadBudget,
        clock: impl Fn() -> u64 + Send + 'static,
    ) -> Result<Self, ProviderError> {
        let record = controller
            .store
            .task(request.attempt.task_id)
            .map_err(|_| ProviderError::Unavailable)?
            .ok_or(ProviderError::StaleAttempt)?;
        let context = record.context.ok_or(ProviderError::StaleAttempt)?;
        if !budget.is_valid() || !valid_perception_id(&request.session_id) || !binding.is_valid() {
            return Err(ProviderError::InvalidRequest);
        }
        if request.entity != controller.config.entity
            || context.context_ref.as_deref() != Some(request.context_ref.as_str())
            || request.deadline_unix_ms != record.deadline
            || request.identity_revision != context.identity_revision
            || request.state_revision != context.state_revision
            || record.state != TaskState::Running
            || record.attempt != request.attempt.attempt_id
            || record.fence != request.attempt.fence
        {
            return Err(ProviderError::StaleAttempt);
        }
        let budget = controller.attempt_recall_budget(request.attempt, budget);
        Ok(Self {
            controller,
            memory,
            binding,
            attempt: request.attempt,
            session_id: request.session_id.clone(),
            clock: Box::new(clock),
            budget: AttemptMemoryBudget::new(budget),
        })
    }
}

impl<E, M> aelia_domain::CapabilitySink for TaskMemorySink<E, M>
where
    E: EnginePort + Send,
    M: aelia_core::ports::memory::MemoryKernel + Send,
{
    fn rejected(&mut self, _: aelia_domain::EngineCapabilityRequest) {}

    fn investigate(
        &mut self,
        request: aelia_domain::EngineMemoryRequest,
        remaining: Duration,
    ) -> aelia_domain::EngineMemoryOutcome {
        if request.attempt != self.attempt || request.session_id != self.session_id {
            return aelia_domain::EngineMemoryOutcome::StaleAttempt;
        }
        let budget = match self.budget.reserve(&request) {
            Ok(budget) => budget,
            Err(error) => return error,
        };
        match self.controller.select_attempt_memory(
            &request,
            &mut self.memory,
            &self.binding,
            (budget, self.budget.published()),
            remaining,
            &self.clock,
        ) {
            Ok(evidence) => self.budget.accept(evidence),
            Err(error) => memory_error(error),
        }
    }
}

impl<E: EnginePort> IngressPort for Controller<E> {
    fn submit(&mut self, event: MessageEvent) -> Result<IngressReceipt, IngressError> {
        self.ingest(event)
    }
}

pub(crate) fn execute_engine(
    engine: &mut impl EnginePort,
    request: &mut EngineRequest,
    recall: Option<&RecallSender>,
) -> (Result<EngineResult, ProviderError>, Option<u64>) {
    if !engine_availability(engine).engine {
        return (Err(ProviderError::Disabled), None);
    }
    let started = Instant::now();
    let output = (|| {
        if let Some(session) = engine.prepare_session(request)? {
            request.session_id = session;
        }
        if recall.is_some() {
            engine.execute_with_capabilities(
                request,
                &mut RecallSink {
                    request,
                    requests: recall,
                },
            )
        } else {
            engine.execute(request)
        }
    })();
    (output, Some(elapsed_us(started)))
}

pub fn elapsed_us(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

fn engine_availability(engine: &impl EnginePort) -> Availability {
    Availability {
        canonical_store: true,
        authority: true,
        engine: engine.capabilities().allows_transient()
            && matches!(
                engine.health(),
                Ok(EngineHealth::Ready | EngineHealth::Degraded)
            ),
    }
}

fn memory_grant(binding: &aelia_domain::MemoryBinding) -> String {
    format!("memory:{}:{}", binding.bank, binding.revision)
}

fn social_context(entity: &EntityId, event: &MessageEvent) -> Result<SocialContext, IngressError> {
    let speaker = event
        .actor
        .as_ref()
        .filter(|_| event.attribution_confident)
        .cloned();
    let audience = match &event.audience {
        PerceptionAudience::Direct { participant }
            if event.scope.kind == aelia_domain::ConversationKind::Direct =>
        {
            if participant
                .as_ref()
                .is_some_and(|actor| !valid_perception_id(actor.as_str()))
            {
                return Err(IngressError::Invalid);
            }
            participant
                .as_ref()
                .or(speaker.as_ref())
                .map_or(Audience::Unknown, |actor| {
                    Audience::Participant(actor.clone())
                })
        }
        PerceptionAudience::Group if event.scope.kind == aelia_domain::ConversationKind::Group => {
            Audience::Group
        }
        PerceptionAudience::Unknown => Audience::Unknown,
        _ => return Err(IngressError::Invalid),
    };
    let addressed_entity = if speaker.is_some()
        && (event.addressed_entity.as_ref() == Some(entity)
            || event.mentions_own_account == Some(true)
            || matches!(audience, Audience::Participant(_)))
    {
        Some(entity.clone())
    } else {
        None
    };
    Ok(SocialContext {
        speaker: speaker.clone(),
        audience,
        addressed_entity: addressed_entity.clone(),
        message: Some(MessageMetadata {
            scope: event.scope.clone(),
            operation: event.operation,
            message_id: event.message_id.clone(),
            speaker,
            addressed_entity,
            mentions: event.mentions.clone(),
            reply_to: event.reply_to.clone(),
            observed_at: event.observed_at,
            occurred_at: event.occurred_at,
            attribution_confident: event.attribution_confident,
        }),
    })
}

fn local_social_audience(
    metadata: Option<&crate::cognitive_decision::DecisionTurnMetadata>,
    speaker: Option<&str>,
) -> Audience {
    use crate::cognitive_decision::LocalAudience;
    match metadata.map_or(LocalAudience::Group, |meta| meta.topology.audience) {
        LocalAudience::Direct => speaker
            .map(|id| Audience::Participant(ActorId::new(id)))
            .unwrap_or(Audience::Unknown),
        LocalAudience::Group => Audience::Group,
        LocalAudience::Unknown => Audience::Unknown,
    }
}

fn hold(
    decision: &mut ParticipationDecision,
    outcome: DecisionOutcome,
    reason: DecisionReason,
    factor: &str,
) {
    decision.outcome = outcome;
    decision.reason = reason;
    decision.rationale_factors.push(DecisionFactor::new(factor));
    decision.recipient = None;
    decision.needs_reasoning = false;
    decision.expiry = None;
    decision.revisit_at = None;
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SemanticTopic {
    label: String,
    priority: TopicPriority,
}

pub(crate) fn affect_eligible(text: &str) -> bool {
    text.len() <= 24 * 1024
        && social_proposal(text).is_some_and(|(meaning, _, _)| {
            matches!(
                meaning,
                SocialMeaning::Conversation | SocialMeaning::Observation
            )
        })
}

fn social_proposal(text: &str) -> Option<(SocialMeaning, Option<String>, Option<SemanticTopic>)> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Proposal {
        meaning: SocialMeaning,
        reply: serde_json::Value,
        topic: Option<SemanticTopic>,
    }
    let text = text.trim();
    let text = text
        .strip_prefix("```json")
        .and_then(|body| body.strip_suffix("```"))
        .map_or(text, str::trim);
    let Proposal {
        meaning,
        reply,
        topic,
    } = serde_json::from_str(text).ok()?;
    let topic = topic.filter(|topic| valid_semantic_topic(&topic.label));
    match (meaning, reply) {
        (SocialMeaning::Observation | SocialMeaning::Boundary, serde_json::Value::Null) => {
            Some((meaning, None, topic))
        }
        (
            SocialMeaning::Greeting | SocialMeaning::Conversation | SocialMeaning::Request,
            serde_json::Value::String(reply),
        ) if !reply.trim().is_empty() && reply.len() <= LocalPresentationDraft::MAX_TEXT_BYTES => {
            Some((meaning, Some(reply), topic))
        }
        _ => None,
    }
}

fn changed(current: &CognitiveState, proposal: &StateProposal) -> bool {
    proposal.after.attention != current.attention
        || proposal.after.affect != current.affect
        || proposal.after.scheduler != current.scheduler
}

#[cfg(test)]
mod decision_tests {
    use super::*;
    use aelia_core::cognitive_decision::Assessment;
    use aelia_domain::{AffectActivation, AffectSignal, AffectValence};

    fn local_turn(speaker: &str, id: &str, text: &str) -> LocalSubmission {
        LocalSubmission {
            speaker: speaker.into(),
            addressed: Some("synthetic-entity".into()),
            text: text.into(),
            request_id: id.into(),
        }
    }

    fn boot_for_decision() -> Controller<DisabledEngine> {
        let entity = EntityId::new("synthetic-entity");
        let mut config = ControllerConfig::new(entity.clone(), 1000);
        config.decision_public_topics = vec!["public-gardening".into()];
        Controller::boot_at(
            config,
            SqliteStore::in_memory(&entity).unwrap(),
            DisabledEngine,
            0,
        )
        .unwrap()
    }

    fn observe() -> Assessment {
        Assessment {
            participation: DecisionOutcome::Observe,
            explicit_silence: true,
            addressing: "none".into(),
            relevance: 2.0,
            deep_reasoning: false,
            retrieval: false,
            significance: 2.0,
            affect: None,
            topic: None,
            evidence: vec!["cds-request:synthetic".into()],
        }
    }

    #[test]
    fn projection_reuses_eligible_group_input_without_crossing_disclosure_or_session() {
        let mut controller = boot_for_decision();
        use crate::cognitive_decision::{DecisionTurnMetadata, LocalAudience, LocalTopology};
        let group = DecisionTurnMetadata {
            topology: LocalTopology {
                audience: LocalAudience::Group,
                reply_to: None,
            },
            line: None,
        };
        for (speaker, id, text, session, result) in [
            (
                "one",
                "private",
                "private-marker",
                1,
                Err(aelia_domain::InferenceFailureKind::DisclosureNotAllowed),
            ),
            ("two", "foreign", "foreign-speaker-marker", 1, Ok(observe())),
            (
                "one",
                "previous",
                "previous-session-marker",
                2,
                Ok(observe()),
            ),
            (
                "one",
                "eligible",
                "eligible-same-speaker-input",
                1,
                Ok(observe()),
            ),
        ] {
            controller
                .defer_cognition(
                    &local_turn(speaker, id, text),
                    Some(session),
                    None,
                    1,
                    Some(result),
                    (id != "private").then_some(&group),
                )
                .unwrap();
        }
        controller.remember_working_reply(1, 1, 100, &ActorId::new("one"), "derived-reply-marker");
        let projected = controller
            .prepare_decision(
                &local_turn("one", "new", "Synthetic observation"),
                Some(1),
                2,
                &group,
            )
            .unwrap()
            .unwrap();
        let observations: Vec<_> = projected
            .history
            .iter()
            .map(|item| item.observation.as_str())
            .collect();
        assert_eq!(
            observations,
            ["foreign-speaker-marker", "eligible-same-speaker-input"]
        );
        assert_ne!(projected.history[0].speaker, projected.history[1].speaker);
        assert!(projected.connected_history);
        assert!(!projected.request.state["attribution"].contains("synthetic-entity"));
        assert_eq!(projected.topics, vec!["public-gardening"]);
        assert!(
            controller
                .prepare_decision(
                    &local_turn("one", "eligible", "Any text"),
                    Some(1),
                    2,
                    &group
                )
                .unwrap()
                .is_none()
        );
        assert!(
            controller
                .prepare_decision(
                    &local_turn("synthetic-entity", "own", "Own output"),
                    Some(1),
                    2,
                    &group,
                )
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn direct_reply_reference_requires_same_session_and_dyad() {
        use crate::cognitive_decision::{DecisionTurnMetadata, LocalAudience, LocalTopology};
        let mut controller = boot_for_decision();
        let metadata = |line, audience, reply_to| DecisionTurnMetadata {
            topology: LocalTopology { audience, reply_to },
            line: Some(line),
        };
        for (line, speaker, recipient, session, audience) in [
            (1, "one", "synthetic-entity", 1, LocalAudience::Direct),
            (2, "two", "synthetic-entity", 1, LocalAudience::Direct),
            (3, "one", "two", 1, LocalAudience::Direct),
            (4, "one", "synthetic-entity", 2, LocalAudience::Direct),
            (5, "one", "synthetic-entity", 1, LocalAudience::Group),
        ] {
            let mut input = local_turn(speaker, &format!("prior-{line}"), &"text ".repeat(900));
            input.addressed = Some(recipient.into());
            controller
                .defer_cognition(
                    &input,
                    Some(session),
                    None,
                    line,
                    Some(Ok(observe())),
                    Some(&metadata(line, audience, None)),
                )
                .unwrap();
        }
        let input = local_turn("one", "next", "Continue the earlier direct conversation.");
        let projection = controller
            .prepare_decision(
                &input,
                Some(1),
                6,
                &metadata(6, LocalAudience::Direct, Some(1)),
            )
            .unwrap()
            .unwrap();
        assert!(projection.connected_history);
        assert_eq!(projection.history.len(), 1);
        assert_eq!(projection.history[0].turn, 1);
        assert_eq!(projection.history[0].importance, 4);
        assert_eq!(projection.history[0].observation.len(), 4500);
        for denied in 2..=5 {
            assert!(matches!(
                controller.prepare_decision(
                    &input,
                    Some(1),
                    6,
                    &metadata(6, LocalAudience::Direct, Some(denied))
                ),
                Err(ControllerError::InvalidInput)
            ));
        }
        let unknown = controller
            .prepare_decision(
                &input,
                Some(1),
                6,
                &metadata(6, LocalAudience::Unknown, None),
            )
            .unwrap()
            .unwrap();
        assert!(unknown.history.is_empty());
        assert!(!unknown.connected_history);
    }

    #[test]
    fn attested_deferral_closes_once_with_fresh_semantic_decision() {
        use crate::cognitive_decision::{DecisionTurnMetadata, LocalAudience, LocalTopology};
        let mut controller = boot_for_decision();
        controller.config.deadline_ms = 5000;
        let terminal = LocalTerminal(1);
        let metadata = DecisionTurnMetadata {
            line: Some(1),
            topology: LocalTopology {
                audience: LocalAudience::Direct,
                reply_to: None,
            },
        };
        let mut first = observe();
        first.participation = DecisionOutcome::Defer;
        first.addressing = "entity".into();
        let deferred = controller
            .defer_cognition(
                &local_turn("one", "deferred", "Can you check the tray when ready?"),
                Some(1),
                Some(terminal),
                1,
                Some(Ok(first)),
                Some(&metadata),
            )
            .unwrap();
        assert_eq!(deferred.decision.outcome, DecisionOutcome::Defer);
        assert!(controller.prepare_reassessment(1000).unwrap().is_none());
        let (entry, work) = controller.prepare_reassessment(1001).unwrap().unwrap();
        assert_eq!(entry.terminal, Some(terminal));
        assert_eq!(entry.expires_at, 5001);
        assert!(work.history.is_empty());
        assert!(work.request.state.contains_key("reassessment"));
        let mut next = observe();
        next.participation = DecisionOutcome::Respond;
        next.addressing = "entity".into();
        let resumed = controller
            .finish_reassessment(&entry, 1002, Ok(next))
            .unwrap();
        assert_eq!(resumed.decision.outcome, DecisionOutcome::Respond);
        assert!(
            resumed
                .decision
                .trigger_refs
                .contains(&deferred.decision.decision_id)
        );
        assert!(resumed.task_id.is_none());
        assert!(controller.prepare_reassessment(1003).unwrap().is_none());
        assert!(
            controller
                .finish_reassessment(&entry, 1003, Ok(observe()))
                .is_err()
        );
    }

    #[test]
    fn silent_adoption_is_canonical_and_semantic_defer_never_falls_back() {
        let mut controller = boot_for_decision();
        let mut assessment = observe();
        assessment.affect = Some(AffectSignal {
            valence: AffectValence::Positive,
            activation: AffectActivation::Neutral,
            strength_percent: 100,
        });
        assessment.topic = Some(("public-gardening".into(), TopicPriority::Substantive));
        let observed = controller
            .defer_cognition(
                &local_turn("one", "observed", "An achievement"),
                Some(1),
                None,
                1,
                Some(Ok(assessment)),
                None,
            )
            .unwrap();
        assert_eq!(observed.decision.reason, DecisionReason::ExplicitSilence);
        assert!(observed.task_id.is_none());
        assert!(observed.local_output.is_none());
        let adopted = controller.current_state().unwrap();
        assert_eq!(adopted.revision, observed.state_revision);
        assert_eq!(adopted.affect.valence, 0.08);
        assert!(adopted.attention.salience_of("public-gardening") > 0.0);
        let mut assessment = observe();
        assessment.participation = DecisionOutcome::Defer;
        assessment.explicit_silence = false;
        let deferred = controller
            .defer_cognition(
                &local_turn("one", "deferred", "A request"),
                Some(1),
                None,
                2,
                Some(Ok(assessment)),
                None,
            )
            .unwrap();
        assert_eq!(deferred.decision.reason, DecisionReason::SemanticDefer);
        assert_eq!(controller.tick(1002), TickOutcome::Deferred);
        assert!(controller.store().next_defer().unwrap().is_none());
        let settled = controller.store().last_participation().unwrap().unwrap();
        assert_eq!(
            settled.decision.reason,
            DecisionReason::SemanticReassessmentUnavailable
        );
        assert!(
            controller
                .store()
                .task_record_for_decision(&settled.decision.decision_id)
                .unwrap()
                .is_none()
        );
    }
}

fn turn_outcome(record: ParticipationRecord, task_id: Option<TaskId>) -> IngestOutcome {
    IngestOutcome {
        state_revision: record.decision.state_revision,
        decision: record.decision,
        sequence: record.sequence,
        task_id,
        local_output: None,
        engine_error: None,
        status: LocalTurnStatus::DecisionOnly,
        engine_attempt: None,
        presentation: None,
    }
}
