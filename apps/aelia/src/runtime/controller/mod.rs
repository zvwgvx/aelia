#![forbid(unsafe_code)]

//! Long-lived Task 8 controller slice.
//!
//! Adopted cognitive state, participation decisions and required ingress
//! checkpoints share the canonical transaction boundary. Raw input and
//! local output remain volatile; platform ingress cannot invoke a local
//! engine or a sender.

mod admission;
mod delivery;
mod execution;
mod lifecycle;
mod memory;

use aelia_core::cognition::{
    CognitiveDynamics, ObservationInput, TopicPriority, valid_semantic_topic,
};
use aelia_core::executive::scheduler::CognitiveScheduler;
use aelia_core::executive::{CognitiveView, Executive, Observation, SocialMeaning};
use aelia_core::lifecycle::{Availability, Capability, Lifecycle, LifecycleState};
use aelia_core::perception::{IngressDecision, PerceptionPolicy};
use aelia_core::ports::perception::IngressPort;
use aelia_core::state::kernel::{StateKernel, StateKernelError, StateStore};
use aelia_core::tasks::TransitionError;
use aelia_domain::{
    ActorId, AppConfig, AttemptRef, AttemptResult, AttentionScope, Audience, CheckpointTransition,
    CognitionConfig, CognitiveState, CommitError, ConversationScope, DecisionFactor,
    DecisionOutcome, DecisionReason, DeliveryId, EngineCancelStatus, EngineFailure, EngineHealth,
    EnginePort, EngineRequest, EngineResult, EntityId, ExecutionBudget, IngressError,
    IngressReceipt, Interest, LocalPresentationIntent, LocalPresentationReceipt, LocalTerminal,
    MessageContent, MessageEvent, MessageMetadata, MessageOperation, Origin, ParticipationDecision,
    PerceptionAudience, PerceptionConfig, Platform, PlatformReceipt, ProviderError, ReplyReference,
    RouteId, SemanticTopic, SocialContext, StateProposal, TaskCommand, TaskId, TaskOutcome,
    TaskState, valid_perception_id,
};
use aelia_infra::storage::{
    ActionGateway, DeliveryError, DispatchClaim, EngineAttemptDiagnostic, GoalSpec,
    LocalDispatchClaim, LocalPresentationDraft, LocalRenderCompletion, ParticipationCommit,
    ParticipationError, ParticipationRecord, SqliteStore, TaskCommitError, message_source_key,
    target_for,
};
pub use execution::elapsed_us;
use execution::engine_availability;
pub(crate) use execution::execute_engine;
pub use memory::TaskMemorySink;
use memory::memory_grant;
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
    decision: Option<crate::runtime::cognition::decision::DecisionResult>,
    disclosure: Option<&'a crate::runtime::cognition::decision::DecisionTurnMetadata>,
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
    decision: Option<crate::runtime::cognition::decision::DecisionResult>,
    disclosure: Option<&'a crate::runtime::cognition::decision::DecisionTurnMetadata>,
    deferred_text_expiry: Option<u64>,
}

#[derive(Clone)]
pub(crate) struct DeferredText {
    decision_id: String,
    pub(crate) expires_at: u64,
    social: SocialContext,
    text: String,
    authority: InputAuthority,
    memory_query: Option<String>,
    deadline: Option<u64>,
    chat_session: Option<u64>,
    pub(crate) terminal: Option<LocalTerminal>,
    disclosure: Option<crate::runtime::cognition::decision::DecisionTurnMetadata>,
    identity_revision: u64,
}

struct WorkingItem {
    session: u64,
    observed_at: u64,
    sequence: u64,
    input: bool,
    scope: Option<ConversationScope>,
    audience: Audience,
    disclosure: Option<crate::runtime::cognition::decision::DecisionTurnMetadata>,
    speaker: Option<ActorId>,
    addressed: Option<String>,
    text: String,
}

impl WorkingItem {
    fn shares_reasoning_audience(&self, audience: &Audience, entity: &EntityId) -> bool {
        match audience {
            Audience::Group => self.audience == Audience::Group,
            Audience::Participant(actor) => {
                &self.audience == audience
                    && if self.input {
                        self.speaker.as_ref() == Some(actor)
                            && self.addressed.as_deref() == Some(entity.as_str())
                    } else {
                        self.addressed.as_deref() == Some(actor.as_str())
                    }
            }
            Audience::Unknown => false,
        }
    }

    fn shares_decision_history(
        &self,
        turn: (&str, Option<&str>),
        session: Option<u64>,
        now: u64,
        scope: Option<&ConversationScope>,
        meta: &crate::runtime::cognition::decision::DecisionTurnMetadata,
    ) -> bool {
        self.input
            && Some(self.session) == session
            && self.scope.as_ref() == scope
            && now.saturating_sub(self.observed_at) < WORKING_CONTEXT_TTL_MS
            && self.disclosure.as_ref().is_some_and(|prior| {
                prior.topology.audience == meta.topology.audience
                    && (meta.line.is_none() || prior.line != meta.line)
            })
            && self
                .speaker
                .as_ref()
                .is_some_and(|actor| match self.audience {
                    Audience::Group => true,
                    Audience::Participant(_) => {
                        turn.1.is_some()
                            && actor.as_str() == turn.0
                            && self.addressed.as_deref() == turn.1
                    }
                    Audience::Unknown => false,
                })
    }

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
    memory_read_bindings: Vec<aelia_domain::MemoryBinding>,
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
        disclosure: &crate::runtime::cognition::decision::DecisionTurnMetadata,
    ) -> Result<Option<crate::runtime::cognition::decision::DecisionWork>, ControllerError> {
        self.prepare_decision_work(turn, session, now, disclosure, true)
    }

    fn prepare_decision_work(
        &self,
        turn: &LocalSubmission,
        session: Option<u64>,
        now: u64,
        disclosure: &crate::runtime::cognition::decision::DecisionTurnMetadata,
        allow_follow_up: bool,
    ) -> Result<Option<crate::runtime::cognition::decision::DecisionWork>, ControllerError> {
        use crate::runtime::cognition::decision::{ConversationTurn, LocalAudience};
        self.require_ready()?;
        if !valid_perception_id(&turn.speaker)
            || turn
                .addressed
                .as_deref()
                .is_some_and(|id| !valid_perception_id(id))
            || !valid_perception_id(&turn.request_id)
            || !disclosure.nonconfidential
            || !disclosure.topology.is_valid()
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
        let scope = local_chat_scope(Some(disclosure), &audience);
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
            if !meta.nonconfidential
                || !item.shares_decision_history(
                    (&turn.speaker, turn.addressed.as_deref()),
                    session,
                    now,
                    scope.as_ref(),
                    disclosure,
                )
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
        let follow_up = if allow_follow_up
            && turn.addressed.as_deref() == Some(entity)
            && audience == Audience::Group
            && disclosure.line.is_some()
            && session.is_some()
            && self.follow_up_allowed(&current, now)?
        {
            if let Some(line) = disclosure.topology.reply_to {
                let opening = self.working.iter().find(|item| {
                    Some(item.session) == session
                        && item.scope == scope
                        && item.input
                        && item.audience == Audience::Group
                        && item
                            .speaker
                            .as_ref()
                            .is_some_and(|actor| actor.as_str() == turn.speaker)
                        && item.addressed.as_deref() == Some(entity)
                        && item
                            .disclosure
                            .as_ref()
                            .is_some_and(|meta| meta.nonconfidential && meta.line == Some(line))
                });
                match opening {
                    Some(item) => self
                        .store
                        .follow_up_candidate(item.sequence, now)
                        .map_err(CommitError::from)?,
                    None => None,
                }
            } else if self
                .config
                .cognition
                .interests
                .iter()
                .any(|interest| topics.contains(&interest.topic))
                && self
                    .store
                    .may_open_follow_up(now, self.config.cognition.scheduler_quota)
                    .map_err(CommitError::from)?
            {
                Some(aelia_core::executive::goals::FollowUpCandidate::Form)
            } else {
                None
            }
        } else {
            None
        };
        let attention_scope = AttentionScope::for_conversation(scope.as_ref(), &audience);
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
                    .attention_for(&attention_scope)
                    .and_then(|attention| attention.focus_topic.as_ref())
                    .filter(|topic| topics.contains(topic))
                    .cloned()
                    .unwrap_or_default(),
            ),
        ]);
        Ok(Some(crate::runtime::cognition::decision::DecisionWork {
            request: aelia_domain::DecisionRequest {
                route: RouteId::CognitiveDecision,
                model: aelia_domain::SYSTEM_ONE_MODEL.into(),
                state,
                questions: aelia_core::cognition::decision::questions(&topics, follow_up),
            },
            topics,
            history,
            follow_up,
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
        decision: Option<crate::runtime::cognition::decision::DecisionResult>,
        disclosure: Option<&crate::runtime::cognition::decision::DecisionTurnMetadata>,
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
    ) -> Result<
        Option<(
            DeferredText,
            crate::runtime::cognition::decision::DecisionWork,
        )>,
        ControllerError,
    > {
        if self.engine_busy
            || self.pending_engine.is_some()
            || self.semantic_dispatch_pending(now)
            || self.quiet_until.is_some_and(|until| now < until)
            || !self.deferred.iter().any(|entry| {
                entry
                    .disclosure
                    .as_ref()
                    .is_some_and(|meta| meta.nonconfidential)
                    && entry.expires_at > now
            })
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
        if !disclosure.nonconfidential || self.store.identity_revision()? != entry.identity_revision
        {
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
        let Some(mut work) =
            self.prepare_decision_work(&input, entry.chat_session, now, disclosure, false)?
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
        result: crate::runtime::cognition::decision::DecisionResult,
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
            disclosure: entry.disclosure.as_ref(),
            deferred_text_expiry: Some(entry.expires_at),
        };
        let result = self.evaluate_turn(turn, || now);
        self.note_failure(&result);
        result
    }

    fn follow_up_allowed(&self, state: &CognitiveState, now: u64) -> Result<bool, ControllerError> {
        use aelia_core::resource_governor::{ResourceDecision, ResourceGovernor, WorkClass};
        if self.engine_busy
            || self.pending_engine.is_some()
            || self.semantic_dispatch_pending(now)
            || self.quiet_until.is_some_and(|until| now < until)
            || state.affect.valence <= aelia_core::executive::DISTRESS_VALENCE_THRESHOLD
            || !self.scheduler.may_form(state, now)
        {
            return Ok(false);
        }
        Ok(ResourceGovernor::default().decide(
            self.store.task_usage(false)?,
            WorkClass::Background(ExecutionBudget {
                max_output_tokens: 0,
                max_wall_ms: 1,
                requires_engine: false,
            }),
        ) == ResourceDecision::Admit)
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

    pub fn perception_config(&self) -> &PerceptionConfig {
        &self.config.perception
    }

    pub fn last_decision(&self) -> Option<&ParticipationDecision> {
        self.last_decision.as_ref()
    }

    pub fn pending_defer(&self) -> Result<Option<ParticipationRecord>, CommitError> {
        self.store.next_defer()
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
        let submitted_scope = local_chat_scope(turn.disclosure, &turn.social.audience);
        let local_scope = if let Some(parent) = turn.closes_defer {
            let original = self.store.local_chat_scope_for(parent)?;
            if submitted_scope.is_some() && submitted_scope != original {
                return Err(ControllerError::InvalidInput);
            }
            original
        } else {
            submitted_scope
        };
        if let Some(source_key) = turn.source_key
            && let Some(record) = self.store.participation_for_source(source_key)?
        {
            if matches!(turn.authority, InputAuthority::Local)
                && (self
                    .store
                    .local_chat_scope_for(&record.decision.decision_id)?
                    != local_scope
                    || record.decision.audience != turn.social.audience
                    || record
                        .decision
                        .recipient
                        .as_ref()
                        .is_some_and(|recipient| turn.social.speaker.as_ref() != Some(recipient)))
            {
                return Err(ControllerError::Task(TransitionError::Conflict));
            }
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

        if turn.closes_defer.is_none()
            && let Some(meta) = turn.disclosure
            && let Some(prior) = meta.topology.reply_to
            && !self.working.iter().any(|item| {
                turn.social.speaker.as_ref().is_some_and(|speaker| {
                    item.shares_decision_history(
                        (
                            speaker.as_str(),
                            turn.social.addressed_entity.as_ref().map(EntityId::as_str),
                        ),
                        turn.chat_session,
                        now,
                        local_scope.as_ref(),
                        meta,
                    ) && item.disclosure.as_ref().is_some_and(|opening| {
                        opening.line == Some(prior)
                            && (!meta.nonconfidential || opening.nonconfidential)
                    })
                })
            })
        {
            return Err(ControllerError::InvalidInput);
        }
        let identity_revision = self.store.identity_revision()?;
        let scope = turn
            .social
            .message
            .as_ref()
            .map(|message| &message.scope)
            .or(local_scope.as_ref());
        let attention_scope = AttentionScope::for_conversation(scope, &turn.social.audience);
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
        let interaction = scope
            .filter(|_| {
                !own && turn.closes_defer.is_none()
                    && turn.source_key.is_some()
                    && turn.text.is_some()
            })
            .and_then(|scope| {
                aelia_core::state::social::SocialObservation::from_ingress(
                    &self.config.entity,
                    &turn.social,
                    scope,
                    now,
                )
            });
        let relationship = if let Some(observation) = &interaction {
            self.store
                .scoped_relationship(observation.scope(), observation.actor(), now)?
        } else {
            None
        };
        let mut proposal = None;
        if let Some(assessment) = assessment.filter(|_| !own && turn.closes_defer.is_none()) {
            let topic = assessment
                .topic
                .as_ref()
                .map(|(label, priority)| SemanticTopic {
                    label: label.clone(),
                    priority: *priority,
                    addressed,
                });
            proposal = assessment
                .affect
                .and_then(|signal| {
                    self.dynamics.apply_affect_in_scope(
                        current,
                        topic.as_ref(),
                        signal,
                        &attention_scope,
                        turn.evidence.into(),
                        now,
                    )
                })
                .or_else(|| {
                    topic.as_ref().and_then(|stimulus| {
                        self.dynamics.attend_in_scope(
                            current,
                            stimulus,
                            &attention_scope,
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
                .with_attention_scope(attention_scope.clone())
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
        let mut decision = self.executive.evaluate_in_scope(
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
            &attention_scope,
        );
        if let Some(assessment) = assessment.filter(|_| !own) {
            self.executive.apply_assessment(
                &mut decision,
                &turn.social,
                assessment,
                &self.config.entity,
                self.engine_busy || self.semantic_dispatch_pending(now),
                now,
            );
            if self
                .executive
                .can_apply_quiet_persona(&decision, &turn.social, assessment)
            {
                let identity = self
                    .store
                    .identity_projection()
                    .map_err(|_| CommitError::Unavailable)?;
                let persona = aelia_core::identity::PersonaView::at_revision(
                    &identity,
                    &self.config.entity,
                    identity_revision,
                )
                .map_err(|_| CommitError::Unavailable)?;
                self.executive
                    .apply_persona(&mut decision, &turn.social, assessment, &persona);
            }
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
        let mut reciprocal = None;
        if interaction.is_some()
            && matches!(turn.authority, InputAuthority::Platform(_))
            && let Some(query) =
                PerceptionPolicy::new(&self.config.perception).relationship_query(&turn.social, now)
            && let Some(context) = self.store.relationship_context(&query)?
        {
            reciprocal = Some(context.evidence_sequence());
            self.executive.apply_relationship(&mut decision, &context);
        }
        if let Some(relationship) = &relationship {
            self.executive
                .annotate_social_history(&mut decision, relationship);
        }
        if eligible_engine {
            if let Some((binding, _)) = self.memory.as_ref()
                && turn.memory_query.is_some()
                && binding.conversation.as_ref() == scope
            {
                self.store.validate_provider_binding(binding)?;
                decision.grant_refs.push(memory_grant(binding));
            } else if assessment.is_none_or(|signal| signal.retrieval)
                || relationship
                    .as_ref()
                    .is_some_and(|view| view.recurring_direct_contact())
            {
                let permitted_scope = scope.is_some() || turn.disclosure.is_none();
                if permitted_scope
                    && let Some(binding) = self
                        .memory_read_bindings
                        .iter()
                        .find(|binding| binding.conversation.as_ref() == scope)
                {
                    match self.store.validate_provider_binding(binding) {
                        Ok(()) => {
                            decision.grant_refs.push(memory_grant(binding));
                            if (scope.is_some() || assessment.is_some())
                                && !assessment.is_some_and(|signal| signal.deep_reasoning)
                            {
                                decision.grant_refs.push("memory-budget:default".into());
                            }
                        }
                        Err(CommitError::InvalidInput | CommitError::Unavailable) => {}
                        Err(error) => return Err(error.into()),
                    }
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
            let revision = aelia_core::cognition::decision::policy_revision(
                assessment.and_then(|a| a.follow_up.map(|(candidate, _)| candidate)),
            );
            decision.context_ref = Some(format!("cds-context:{revision}:{}", decision.decision_id));
        } else if eligible_engine {
            decision.context_ref = Some(format!(
                "context:{}:{}",
                if self.config.semantic_dialogue {
                    aelia_core::context::prompts::SOCIAL_DIALOGUE.revision
                } else {
                    aelia_core::context::prompts::LOCAL_REASONING.revision
                },
                decision.decision_id
            ));
        }
        use aelia_core::executive::goals::{FollowUpCandidate, FollowUpPlan};
        let mut follow_up = None;
        if addressed
            && matches!(turn.authority, InputAuthority::Local)
            && turn.closes_defer.is_none()
            && turn.text.is_some()
            && turn.social.audience == Audience::Group
            && decision.outcome == DecisionOutcome::Observe
            && let (Some(assessment), Some(meta), Some(session), Some(terminal)) = (
                assessment,
                turn.disclosure,
                turn.chat_session,
                turn.terminal,
            )
            && session == terminal.0
            && meta.line.is_some()
            && assessment.follow_up.is_some()
            && self.follow_up_allowed(adopted, now)?
            && let Some(plan) = self.executive.select_follow_up(
                assessment,
                adopted,
                &self.config.cognition,
                &attention_scope,
            )
        {
            let eligible = match &plan {
                FollowUpPlan::Form { topic, .. } => {
                    meta.topology.reply_to.is_none()
                        && self.config.decision_public_topics.contains(topic)
                }
                FollowUpPlan::Review {
                    opening_sequence,
                    revision,
                    ..
                } => {
                    let matches_opening = meta.topology.reply_to.is_some_and(|line| {
                        self.working.iter().any(|item| {
                            item.sequence == *opening_sequence
                                && item.session == session
                                && item.scope == local_scope
                                && item.input
                                && item.audience == Audience::Group
                                && item.speaker == turn.social.speaker
                                && item.addressed.as_deref() == Some(self.config.entity.as_str())
                                && now.saturating_sub(item.observed_at) < WORKING_CONTEXT_TTL_MS
                                && item.disclosure.as_ref().is_some_and(|meta| {
                                    meta.nonconfidential && meta.line == Some(line)
                                })
                        })
                    });
                    matches_opening && self.store.follow_up_candidate(*opening_sequence, now)
                        .map_err(CommitError::from)?
                        .is_some_and(|candidate| matches!(candidate, FollowUpCandidate::Review { revision: current, .. } if current == *revision))
                }
            };
            if eligible
                && let Some(mut intention) = self.scheduler.follow_up_proposal(
                    current,
                    proposal.as_ref(),
                    turn.evidence,
                    now,
                )
            {
                intention.attention_scope = attention_scope;
                let after = StateKernel::project(current, &intention, now, &self.config.cognition)?;
                decision.state_revision = after.revision;
                decision
                    .rationale_factors
                    .push(DecisionFactor::new(match &plan {
                        FollowUpPlan::Form { .. } => "internal-follow-up:form",
                        FollowUpPlan::Review { action, .. } => action.as_str(),
                    }));
                proposal = Some(intention);
                follow_up = Some(plan);
            }
        }
        let commit_now = now;
        let committed = self.store.commit_turn(
            ParticipationCommit {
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
            },
            follow_up.as_ref(),
            local_scope.as_ref(),
            interaction
                .as_ref()
                .map(|observation| (observation, reciprocal)),
        )?;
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
            let text_expiry = turn
                .deferred_text_expiry
                .unwrap_or_else(|| now.saturating_add(DEFERRED_TEXT_TTL_MS));
            let limit = if assessment.is_some() {
                deadline
            } else {
                turn.deadline.unwrap_or(u64::MAX)
            };
            self.deferred.push_back(DeferredText {
                decision_id: decision.decision_id.clone(),
                expires_at: text_expiry.min(limit),
                social: turn.social.clone(),
                text: text.into(),
                authority: turn.authority,
                memory_query: turn.memory_query.map(str::to_owned),
                deadline: turn.deadline,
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
                    scope: local_scope.clone(),
                    audience: turn.social.audience.clone(),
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
                self.remember_working_reply(
                    session,
                    commit_now,
                    outcome.sequence,
                    (recipient, &outcome.decision.audience, local_scope),
                    text,
                );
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
        (recipient, audience, scope): (&ActorId, &Audience, Option<ConversationScope>),
        text: &str,
    ) {
        self.remember_working(WorkingItem {
            session,
            observed_at: now,
            sequence,
            input: false,
            scope,
            audience: audience.clone(),
            disclosure: None,
            speaker: Some(ActorId::new(self.config.entity.as_str())),
            addressed: Some(recipient.as_str().to_owned()),
            text: text.into(),
        });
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

    /// Access the owned store (e.g. for status/head inspection in tests).
    pub fn store(&self) -> &SqliteStore {
        &self.store
    }

    pub fn into_store(self) -> SqliteStore {
        self.store
    }
}

fn local_chat_scope(
    metadata: Option<&crate::runtime::cognition::decision::DecisionTurnMetadata>,
    audience: &Audience,
) -> Option<ConversationScope> {
    ConversationScope::local_chat(metadata?.topology.conversation.as_deref()?, audience).ok()
}

fn local_social_audience(
    metadata: Option<&crate::runtime::cognition::decision::DecisionTurnMetadata>,
    speaker: Option<&str>,
) -> Audience {
    use crate::runtime::cognition::decision::LocalAudience;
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
struct TopicProposal {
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

fn social_proposal(text: &str) -> Option<(SocialMeaning, Option<String>, Option<TopicProposal>)> {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Proposal {
        meaning: SocialMeaning,
        reply: serde_json::Value,
        topic: Option<TopicProposal>,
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
        || proposal.after.conversation_attention != current.conversation_attention
        || proposal.after.affect != current.affect
        || proposal.after.scheduler != current.scheduler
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

#[cfg(test)]
mod decision_tests {
    use super::*;
    use aelia_core::cognition::decision::Assessment;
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
            expects_reply: false,
            addressing: "none".into(),
            relevance: 2.0,
            deep_reasoning: false,
            retrieval: false,
            significance: 2.0,
            affect: None,
            topic: None,
            follow_up: None,
            evidence: vec!["cds-request:synthetic".into()],
        }
    }

    #[test]
    fn typed_decline_does_not_admit_a_task_or_presentation() {
        struct ReadyEngine;
        impl EnginePort for ReadyEngine {
            fn capabilities(&self) -> aelia_domain::EngineCapabilities {
                aelia_domain::EngineCapabilities {
                    native_tools_mediated: true,
                    capture_off_verified: true,
                    session_retention_verified: true,
                    token_budget_verified: true,
                    ..Default::default()
                }
            }
            fn execute(&mut self, _: &EngineRequest) -> Result<EngineResult, ProviderError> {
                panic!("a declined turn must not invoke primary reasoning")
            }
            fn cancel(&mut self, _: AttemptRef) -> Result<EngineCancelStatus, ProviderError> {
                Ok(EngineCancelStatus::NoPerTurnCancel)
            }
            fn health(&self) -> Result<EngineHealth, ProviderError> {
                Ok(EngineHealth::Ready)
            }
        }

        let entity = EntityId::new("synthetic-entity");
        let mut controller = Controller::boot_at(
            ControllerConfig::new(entity.clone(), 1_000),
            SqliteStore::in_memory(&entity).unwrap(),
            ReadyEngine,
            0,
        )
        .unwrap();
        let mut assessment = observe();
        assessment.explicit_silence = false;
        assessment.participation = DecisionOutcome::Decline;
        assessment.addressing = "entity".into();
        let turn = controller
            .defer_cognition(
                &local_turn("one", "declined", "Would you join this discussion?"),
                None,
                None,
                1,
                Some(Ok(assessment)),
                None,
            )
            .unwrap();
        assert_eq!(turn.decision.outcome, DecisionOutcome::Decline);
        assert_eq!(turn.decision.reason, DecisionReason::SemanticDecline);
        assert!(!turn.decision.needs_reasoning);
        assert!(turn.decision.recipient.is_none());
        assert!(turn.decision.grant_refs.is_empty());
        assert!(turn.task_id.is_none());
        assert!(turn.local_output.is_none() && turn.presentation.is_none());
        let store = controller.store();
        assert_eq!(
            store
                .participation(&turn.decision.decision_id)
                .unwrap()
                .unwrap()
                .decision,
            turn.decision
        );
        assert!(
            store
                .task_record_for_decision(&turn.decision.decision_id)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn canonical_quiet_preference_is_local_and_never_vetoes_direct_address() {
        use crate::runtime::cognition::decision::{
            DecisionTurnMetadata, LocalAudience, LocalTopology,
        };
        use aelia_domain::{
            CanonicalCommand, PersonaField, PersonaReview, PersonaRevisionProposal,
        };

        let mut controller = boot_for_decision();
        let source = controller
            .store
            .commit(&CanonicalCommand::SetState {
                key: "fixture-persona".into(),
                expected_revision: 0,
                value: 1,
            })
            .unwrap();
        for (revision, field, value) in [
            (1, PersonaField::QuietPreference, "quiet"),
            (2, PersonaField::FocusInterest, "absent private sentinel"),
        ] {
            assert_eq!(
                controller.store.review_persona_field(
                    PersonaRevisionProposal {
                        base_revision: revision,
                        field,
                        value: value.into(),
                        evidence: source.sequence,
                    },
                    1
                ),
                Ok(PersonaReview::Applied {
                    revision: revision + 1
                })
            );
        }
        let meta = DecisionTurnMetadata {
            topology: LocalTopology {
                conversation: None,
                audience: LocalAudience::Group,
                reply_to: None,
            },
            line: Some(1),
            nonconfidential: true,
        };
        let mut open = local_turn(
            "synthetic-speaker",
            "open",
            "Would anyone like to explain this?",
        );
        open.addressed = None;
        let work = controller
            .prepare_decision(&open, Some(2), 2, &meta)
            .unwrap()
            .unwrap();
        assert_eq!(work.identity_revision, 3);
        let offered = format!("{:?}{:?}", work.request.state, work.request.questions);
        for secret in [
            "absent private sentinel",
            "quiet_preference",
            "synthetic-speaker",
        ] {
            assert!(!offered.contains(secret));
        }
        let suggest = |addressing: &str| Assessment {
            participation: DecisionOutcome::Respond,
            explicit_silence: false,
            expects_reply: true,
            addressing: addressing.into(),
            evidence: vec!["cds-request:synthetic".into()],
            ..observe()
        };
        let stayed_silent = controller
            .defer_cognition(
                &open,
                Some(2),
                None,
                2,
                Some(Ok(suggest("group"))),
                Some(&meta),
            )
            .unwrap();
        assert_eq!(stayed_silent.decision.outcome, DecisionOutcome::Observe);
        assert!(
            stayed_silent
                .decision
                .rationale_factors
                .iter()
                .any(|factor| factor.as_str() == "persona-quiet-open-invitation")
        );
        assert!(
            !stayed_silent.decision.needs_reasoning && stayed_silent.decision.grant_refs.is_empty()
        );
        assert!(stayed_silent.task_id.is_none() && stayed_silent.presentation.is_none());

        let direct = local_turn(
            "synthetic-speaker",
            "addressed",
            "Bạn có thể giải thích giúp tôi không?",
        );
        let asked = controller
            .defer_cognition(&direct, Some(2), None, 3, Some(Ok(suggest("group"))), None)
            .unwrap();
        assert_eq!(asked.decision.outcome, DecisionOutcome::Respond);
        assert_eq!(
            asked.decision.recipient,
            Some(ActorId::new("synthetic-speaker"))
        );
        assert!(
            !asked
                .decision
                .rationale_factors
                .iter()
                .any(|factor| factor.as_str() == "persona-quiet-open-invitation")
        );
        assert_eq!(controller.store.identity_revision(), Ok(3));
    }

    #[test]
    fn internal_follow_up_is_bounded_to_the_linked_session_report() {
        use crate::runtime::cognition::decision::{
            DecisionTurnMetadata, LocalAudience, LocalTopology,
        };
        use aelia_core::executive::goals::{FollowUpAdvice, FollowUpCandidate, GoalState};
        let mut controller = boot_for_decision();
        controller
            .config
            .cognition
            .interests
            .push(Interest::new("public-gardening", &[]));
        let meta = |line, reply_to| DecisionTurnMetadata {
            topology: LocalTopology {
                conversation: None,
                audience: LocalAudience::Group,
                reply_to,
            },
            line: Some(line),
            nonconfidential: true,
        };
        let mut assessment = observe();
        assessment.topic = Some(("public-gardening".into(), TopicPriority::Substantive));
        assessment.follow_up = Some((FollowUpCandidate::Form, FollowUpAdvice::Track));
        let initial = local_turn(
            "one",
            "initial",
            "The planting trial is still pending; the next count will show whether anything sprouted.",
        );
        let opening = controller
            .defer_cognition(
                &initial,
                Some(7),
                Some(LocalTerminal(7)),
                1,
                Some(Ok(assessment)),
                Some(&meta(1, None)),
            )
            .unwrap();
        assert_eq!(opening.decision.outcome, DecisionOutcome::Observe);
        assert!(opening.task_id.is_none() && opening.presentation.is_none());
        let id = format!("self-follow-up-{}", opening.sequence);
        let active = controller.store().goal(&id).unwrap().unwrap();
        assert_eq!((active.state, active.revision), (GoalState::Active, 2));
        assert_eq!(controller.current_state().unwrap().scheduler.depth, 1);
        assert!(!controller.store().may_open_follow_up(1, 1).unwrap());
        assert_eq!(controller.store().next_goal_review(1).unwrap(), None);
        let candidate = FollowUpCandidate::Review {
            opening_sequence: opening.sequence,
            revision: 2,
            state: GoalState::Active,
        };
        let other = local_turn("two", "other", "The count was postponed.");
        let link = meta(2, Some(1));
        assert!(
            controller
                .prepare_decision(&other, Some(7), 30_001, &link)
                .unwrap()
                .unwrap()
                .follow_up
                .is_none()
        );
        assert!(
            controller
                .prepare_decision(&initial, Some(8), 30_001, &link)
                .unwrap()
                .is_none()
        );
        let mut forged = observe();
        forged.follow_up = Some((candidate, FollowUpAdvice::Wait));
        controller
            .defer_cognition(
                &other,
                Some(7),
                Some(LocalTerminal(7)),
                30_001,
                Some(Ok(forged)),
                Some(&link),
            )
            .unwrap();
        assert_eq!(controller.store().goal(&id).unwrap(), Some(active));
        assert_eq!(controller.current_state().unwrap().scheduler.depth, 1);

        let update = local_turn(
            "one",
            "wait",
            "The count was postponed until the tray dries.",
        );
        assert!(
            controller
                .prepare_decision(&update, Some(7), 30_000, &meta(3, Some(1)))
                .unwrap()
                .unwrap()
                .follow_up
                .is_none()
        );
        assert!(matches!(
            controller.prepare_decision(&update, Some(8), 30_001, &meta(3, Some(1))),
            Err(ControllerError::InvalidInput)
        ));
        let mut review = |turn: &LocalSubmission, at, line, advice| {
            let metadata = meta(line, Some(1));
            let work = controller
                .prepare_decision(turn, Some(7), at, &metadata)
                .unwrap()
                .unwrap();
            let candidate = work.follow_up.unwrap();
            let question = work.request.questions.get("follow_up").unwrap();
            assert!(!work.request.state.values().any(|value| value.contains(&id)));
            assert!(!question.instructions.contains(&id));
            let mut assessment = observe();
            assessment.follow_up = Some((candidate, advice));
            let result = controller
                .defer_cognition(
                    turn,
                    Some(7),
                    Some(LocalTerminal(7)),
                    at,
                    Some(Ok(assessment)),
                    Some(&metadata),
                )
                .unwrap();
            assert!(result.task_id.is_none() && result.presentation.is_none());
            (
                result.sequence,
                controller.store().goal(&id).unwrap().unwrap(),
            )
        };
        let (_, waiting) = review(&update, 30_001, 3, FollowUpAdvice::Wait);
        assert_eq!((waiting.state, waiting.revision), (GoalState::Suspended, 3));
        let (_, resumed) = review(
            &local_turn(
                "one",
                "resume",
                "The tray is dry again and the count is back on the schedule.",
            ),
            60_001,
            4,
            FollowUpAdvice::Resume,
        );
        assert_eq!((resumed.state, resumed.revision), (GoalState::Active, 4));
        let (report, done) = review(
            &local_turn(
                "one",
                "done",
                "The count is complete: three seedlings sprouted.",
            ),
            90_001,
            5,
            FollowUpAdvice::ReportedResolution,
        );
        assert_eq!(
            (done.state, done.revision),
            (GoalState::Achieved { evidence: report }, 5)
        );
        assert_ne!(report, opening.sequence);
        assert!(
            controller
                .store()
                .follow_up_candidate(opening.sequence, 120_001)
                .unwrap()
                .is_none()
        );
        assert_eq!(controller.store().task_usage(false).unwrap().queued, 0);
        assert_eq!(controller.store().identity_revision().unwrap(), 1);
    }

    #[test]
    fn projection_reuses_eligible_group_input_without_crossing_disclosure_or_session() {
        let mut controller = boot_for_decision();
        use crate::runtime::cognition::decision::{
            DecisionTurnMetadata, LocalAudience, LocalTopology,
        };
        let group = DecisionTurnMetadata {
            topology: LocalTopology {
                conversation: None,
                audience: LocalAudience::Group,
                reply_to: None,
            },
            line: None,
            nonconfidential: true,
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
        controller.remember_working_reply(
            1,
            1,
            100,
            (&ActorId::new("one"), &Audience::Group, None),
            "derived-reply-marker",
        );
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
        use crate::runtime::cognition::decision::{
            DecisionTurnMetadata, LocalAudience, LocalTopology,
        };
        let mut controller = boot_for_decision();
        let metadata = |line, audience, reply_to| DecisionTurnMetadata {
            topology: LocalTopology {
                conversation: None,
                audience,
                reply_to,
            },
            line: Some(line),
            nonconfidential: true,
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
        use crate::runtime::cognition::decision::{
            DecisionTurnMetadata, LocalAudience, LocalTopology,
        };
        let mut controller = boot_for_decision();
        controller.config.deadline_ms = 5000;
        let terminal = LocalTerminal(1);
        let metadata = DecisionTurnMetadata {
            line: Some(1),
            nonconfidential: true,
            topology: LocalTopology {
                conversation: Some("reassessment-dyad".into()),
                audience: LocalAudience::Direct,
                reply_to: None,
            },
        };
        let mut first = observe();
        first.participation = DecisionOutcome::Defer;
        first.explicit_silence = false;
        first.expects_reply = true;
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
        next.explicit_silence = false;
        next.expects_reply = true;
        next.addressing = "entity".into();
        let resumed = controller
            .finish_reassessment(&entry, 1002, Ok(next))
            .unwrap();
        assert_eq!(resumed.decision.outcome, DecisionOutcome::Respond);
        let scope = ConversationScope::local_chat(
            "reassessment-dyad",
            &Audience::Participant(ActorId::new("one")),
        )
        .unwrap();
        assert_eq!(
            controller
                .store
                .local_chat_scope_for(&resumed.decision.decision_id),
            Ok(Some(scope.clone()))
        );
        assert_eq!(
            controller
                .store
                .social_interactions(&scope, &ActorId::new("one"), None, 10)
                .unwrap()
                .len(),
            1
        );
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
    fn semantic_attention_and_affect_follow_a_sequence_without_speech() {
        use crate::runtime::cognition::decision::{
            DecisionTurnMetadata, LocalAudience, LocalTopology,
        };
        let mut controller = boot_for_decision();
        controller
            .config
            .decision_public_topics
            .push("public-weather".into());
        let mut state = controller.current_state().unwrap();
        let metadata = DecisionTurnMetadata {
            topology: LocalTopology {
                conversation: None,
                audience: LocalAudience::Group,
                reply_to: None,
            },
            line: None,
            nonconfidential: true,
        };
        let mut observe_topic =
            |id: &str, peer: &str, (topic, priority): (&str, TopicPriority), affect, now| {
                let mut assessment = observe();
                assessment.topic = Some((topic.into(), priority));
                assessment.affect = affect;
                let mut turn = local_turn("one", id, "Synthetic report");
                turn.addressed = Some(peer.into());
                let result = controller
                    .defer_cognition(
                        &turn,
                        Some(1),
                        None,
                        now,
                        Some(Ok(assessment)),
                        Some(&metadata),
                    )
                    .unwrap();
                assert_eq!(result.decision.outcome, DecisionOutcome::Observe);
                assert!(result.task_id.is_none());
                let after = controller.current_state().unwrap();
                assert_eq!(after.revision, result.state_revision);
                assert_eq!(result.decision.identity_revision, 1);
                after
            };
        let earlier = observe_topic(
            "overheard",
            "two",
            ("public-gardening", TopicPriority::Substantive),
            None,
            1,
        );
        assert_eq!(earlier.revision, state.revision + 1);
        assert!(earlier.attention.focus_topic.is_none());
        assert!((earlier.attention.salience_of("public-gardening") - 0.1125).abs() < 1e-6);
        assert_eq!(earlier.affect, state.affect);

        let positive = AffectSignal {
            valence: AffectValence::Positive,
            activation: AffectActivation::Activating,
            strength_percent: 100,
        };
        let attended = observe_topic(
            "addressed",
            "synthetic-entity",
            ("public-gardening", TopicPriority::Passing),
            Some(positive),
            60_001,
        );
        assert_eq!(attended.revision, earlier.revision + 1);
        assert_eq!(
            attended.attention.focus_topic.as_deref(),
            Some("public-gardening")
        );
        assert!((attended.attention.salience_of("public-gardening") - 0.18125).abs() < 1e-6);
        assert!((attended.affect.valence - 0.08).abs() < 1e-6);
        assert!((attended.affect.arousal - 0.06).abs() < 1e-6);

        let calming = AffectSignal {
            valence: AffectValence::Neutral,
            activation: AffectActivation::Calming,
            strength_percent: 100,
        };
        state = observe_topic(
            "different-topic",
            "two",
            ("public-weather", TopicPriority::Passing),
            Some(calming),
            120_001,
        );
        assert_eq!(state.revision, attended.revision + 1);
        assert_eq!(state.attention.focus_topic, attended.attention.focus_topic);
        assert!((state.attention.salience_of("public-weather") - 0.0375).abs() < 1e-6);
        assert!((state.affect.valence - 0.04).abs() < 1e-6);
        assert!((state.affect.arousal + 0.03).abs() < 1e-6);
        let work = controller
            .prepare_decision(
                &local_turn("one", "next", "Next turn"),
                Some(1),
                120_002,
                &metadata,
            )
            .unwrap()
            .unwrap();
        assert_eq!(work.request.state["public_focus"], "public-gardening");
        assert_eq!(work.history.len(), 3);
        assert_eq!(controller.tick(360_001), TickOutcome::Observed);
        let released = controller.current_state().unwrap();
        assert_eq!(released.revision, state.revision + 1);
        assert!(released.attention.focus_topic.is_none());
        assert_eq!(released.attention.salience_of("public-gardening"), 0.0);
        assert_eq!(released.attention.salience_of("public-weather"), 0.0);
        assert_eq!(released.affect, aelia_domain::AffectState::NEUTRAL);
    }

    #[test]
    fn even_an_allowlisted_focus_stays_with_the_assessed_conversation() {
        use crate::runtime::cognition::decision::{
            DecisionTurnMetadata, LocalAudience, LocalTopology,
        };
        let mut controller = boot_for_decision();
        let meta = |audience| DecisionTurnMetadata {
            topology: LocalTopology {
                audience,
                reply_to: None,
                conversation: Some("same-label".into()),
            },
            nonconfidential: true,
            line: None,
        };
        let direct = meta(LocalAudience::Direct);
        let group = meta(LocalAudience::Group);
        let mut assessment = observe();
        assessment.topic = Some(("public-gardening".into(), TopicPriority::Substantive));
        let outcome = controller
            .defer_cognition(
                &local_turn("fern", "opening", "A report"),
                Some(1),
                None,
                1,
                Some(Ok(assessment)),
                Some(&direct),
            )
            .unwrap();
        assert!(outcome.task_id.is_none());
        for (speaker, metadata, expected) in [
            ("fern", &direct, "public-gardening"),
            ("reed", &direct, ""),
            ("fern", &group, ""),
        ] {
            let work = controller
                .prepare_decision(
                    &local_turn(speaker, "probe", "An unrelated observation"),
                    Some(1),
                    2,
                    metadata,
                )
                .unwrap()
                .unwrap();
            assert_eq!(work.request.state["public_focus"], expected);
        }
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
