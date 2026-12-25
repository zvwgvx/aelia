use aelia_core::{cognition::decision::Assessment, executive::goals::FollowUpCandidate};
use aelia_domain::{DecisionPort, DecisionRequest, InferenceFailure, InferenceFailureKind};
use aelia_infra::inference::{decision::DecisionContextBudget, gateway::LlmGateway};

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct LocalTopology {
    #[serde(default)]
    pub audience: LocalAudience,
    #[serde(default)]
    pub reply_to: Option<u64>,
    #[serde(default)]
    pub conversation: Option<String>,
}

impl LocalTopology {
    pub(crate) fn is_valid(&self) -> bool {
        self.conversation.as_deref().is_none_or(|id| {
            self.audience != LocalAudience::Unknown && aelia_domain::valid_perception_id(id)
        })
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalAudience {
    Group,
    Direct,
    #[default]
    Unknown,
}
use std::{
    sync::{
        Arc,
        mpsc::{self, Receiver, SyncSender},
    },
    time::{Duration, Instant},
};
use tokio::sync::{oneshot, watch};

#[derive(Clone, Debug, Default)]
pub(crate) struct DecisionTurnMetadata {
    pub topology: LocalTopology,
    pub line: Option<u64>,
    pub nonconfidential: bool,
}

pub(crate) type DecisionResult = Result<Assessment, InferenceFailureKind>;

pub(crate) struct DecisionWork {
    pub request: DecisionRequest,
    pub topics: Vec<String>,
    pub history: Vec<ConversationTurn>,
    pub follow_up: Option<FollowUpCandidate>,
    pub connected_history: bool,
    pub policy: aelia_domain::DecisionPolicy,
    pub state_revision: u64,
    pub identity_revision: u64,
}

#[derive(serde::Serialize)]
pub(crate) struct ConversationTurn {
    pub turn: u64,
    pub speaker: String,
    pub recipient: Option<String>,
    pub audience: LocalAudience,
    pub reply_to: Option<u64>,
    pub observation: String,
    #[serde(skip)]
    pub importance: u8,
}

fn terms(text: &str) -> impl Iterator<Item = String> + '_ {
    text.split(|ch: char| !ch.is_alphanumeric())
        .filter(|word| word.chars().take(3).count() == 3)
        .map(str::to_lowercase)
}

impl DecisionWork {
    fn fit(&mut self, budget: &DecisionContextBudget) -> Result<(), InferenceFailure> {
        let exceeds = || InferenceFailure {
            kind: InferenceFailureKind::InvalidRequest,
            detail: "current decision context exceeds the extended token budget",
            upstream_status: None,
            may_have_executed: false,
        };
        let observation = self.request.state.get("observation").ok_or_else(exceeds)?;
        let observation_terms: std::collections::HashSet<_> = terms(observation).collect();
        let focus = self.request.state.get("public_focus");
        self.topics.sort_by_cached_key(|topic| {
            let overlap = terms(topic)
                .filter(|word| observation_terms.contains(word))
                .count();
            (
                std::cmp::Reverse(overlap),
                std::cmp::Reverse(Some(topic) == focus),
                topic.clone(),
            )
        });
        self.request.questions =
            aelia_core::cognition::decision::questions(&self.topics, self.follow_up);
        let mut base = budget.request_tokens(&self.request)?;
        let available_topics = self.topics.len();
        while base > budget.extended() && self.topics.pop().is_some() {
            if self.topics.is_empty() && self.follow_up == Some(FollowUpCandidate::Form) {
                self.follow_up = None;
            }
            self.request.questions =
                aelia_core::cognition::decision::questions(&self.topics, self.follow_up);
            base = budget.request_tokens(&self.request)?;
        }
        if self.topics.len() != available_topics {
            self.request.state.insert(
                "topic_coverage".into(),
                format!(
                    "{}/{} eligible topics fit. Select none if the observation's topic is missing.",
                    self.topics.len(),
                    available_topics
                ),
            );
            base = budget.request_tokens(&self.request)?;
        }
        let mut ranked = std::mem::take(&mut self.history);
        ranked.sort_by_cached_key(|item| {
            let overlap = terms(&item.observation)
                .filter(|word| observation_terms.contains(word))
                .collect::<std::collections::HashSet<_>>()
                .len();
            (
                std::cmp::Reverse(item.importance),
                std::cmp::Reverse(overlap),
                std::cmp::Reverse(item.turn),
            )
        });
        let cost = |item: &ConversationTurn| -> Result<usize, InferenceFailure> {
            let value = serde_json::to_string(item).map_err(|_| exceeds())?;
            budget.text_tokens(&value).map(|tokens| tokens + 8)
        };
        let essential = ranked
            .iter()
            .take_while(|item| item.importance >= 3)
            .try_fold(base, |total, item| cost(item).map(|tokens| total + tokens))?;
        let limit = if self.connected_history || essential > budget.initial() {
            budget.extended()
        } else {
            budget.initial()
        };
        if base > limit {
            return Err(exceeds());
        }
        let available = ranked.len();
        let mut used = base;
        let mut selected = Vec::new();
        for item in ranked {
            let tokens = cost(&item)?;
            if used + tokens <= limit {
                used += tokens;
                selected.push(item);
            } else if item.importance == 4 {
                return Err(exceeds());
            }
        }
        let render = |request: &mut DecisionRequest,
                      selected: &[ConversationTurn]|
         -> Result<(), InferenceFailure> {
            let mut chronological: Vec<_> = selected.iter().collect();
            chronological.sort_by_key(|turn| turn.turn);
            request.state.insert(
                "conversation".into(),
                serde_json::to_string(&chronological).map_err(|_| exceeds())?,
            );
            request.state.insert("context_coverage".into(), format!("History: {}/{available} eligible turns selected by relevance and tokens. Reply pointers can reference omitted turns; never infer their contents.", selected.len()));
            Ok(())
        };
        loop {
            render(&mut self.request, &selected)?;
            if budget.request_tokens(&self.request)? <= limit {
                return Ok(());
            }
            if selected.pop().is_none_or(|item| item.importance == 4) {
                return Err(exceeds());
            }
        }
    }
}

pub(crate) struct DecisionLane {
    jobs: SyncSender<Job>,
    pub timeout: Duration,
}

struct Job {
    work: DecisionWork,
    deadline: Instant,
    stop: oneshot::Receiver<()>,
    terminal: watch::Receiver<bool>,
    result: SyncSender<Result<Assessment, InferenceFailure>>,
}

pub(crate) struct PendingDecision {
    _stop: oneshot::Sender<()>,
    pub result: Receiver<Result<Assessment, InferenceFailure>>,
    pub deadline: Instant,
    pub state_revision: u64,
    pub identity_revision: u64,
}

impl DecisionLane {
    pub fn start(gateway: Arc<LlmGateway>, timeout: Duration) -> std::io::Result<Self> {
        let budget = gateway
            .decision_context_budget()
            .ok_or_else(|| std::io::Error::other("missing decision budget"))?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let (jobs, queue) = mpsc::sync_channel::<Job>(1);
        let worker_budget = budget;
        std::thread::Builder::new().name("aelia-system-one".into()).spawn(move || {
            while let Ok(job) = queue.recv() {
                let Job {mut work, deadline, stop, mut terminal, result} = job;
                if let Err(error) = work.fit(&worker_budget) {
                    let _ = result.send(Err(error));
                    continue;
                }
                let answer = runtime.block_on(gateway.decide(work.request, deadline, async move {
                    tokio::select! { _ = stop => {}, _ = terminal.wait_for(|connected| !connected) => {} }
                }));
                let answer = answer.and_then(|response| Assessment::from_response(response, &work.topics, work.policy, work.follow_up).ok_or(InferenceFailure { kind: InferenceFailureKind::InvalidResponse, detail: "incomplete cognitive assessment", upstream_status: None, may_have_executed: true }));
                let _ = result.send(answer);
            }
        })?;
        Ok(Self { jobs, timeout })
    }

    pub fn submit(
        &self,
        work: DecisionWork,
        terminal: watch::Receiver<bool>,
    ) -> Result<PendingDecision, InferenceFailureKind> {
        self.submit_within(work, terminal, self.timeout)
    }

    pub fn submit_within(
        &self,
        work: DecisionWork,
        terminal: watch::Receiver<bool>,
        remaining: Duration,
    ) -> Result<PendingDecision, InferenceFailureKind> {
        let (stop, stopped) = oneshot::channel();
        let (result, response) = mpsc::sync_channel(1);
        let (state_revision, identity_revision) = (work.state_revision, work.identity_revision);
        let deadline = Instant::now() + self.timeout.min(remaining);
        self.jobs
            .try_send(Job {
                work,
                deadline,
                stop: stopped,
                terminal,
                result,
            })
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => InferenceFailureKind::Busy,
                mpsc::TrySendError::Disconnected(_) => InferenceFailureKind::Unavailable,
            })?;
        Ok(PendingDecision {
            _stop: stop,
            result: response,
            deadline,
            state_revision,
            identity_revision,
        })
    }
}
