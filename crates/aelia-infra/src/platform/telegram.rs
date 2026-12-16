//! Offline Telegram Bot API message normalization and polling coordination.
//!
//! This module deliberately performs no network, credential or storage access.
//! Wire payloads are untrusted; only the fields needed for the text-first
//! contract are extracted. Message content is omitted from debug output.

use serde_json::Value;
use std::{collections::VecDeque, fmt};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChatKind {
    Private,
    Group,
    Supergroup,
    Channel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageOperation {
    Create,
    Edit,
}

/// Telegram may supply both fields, including for messages sent on behalf of a chat.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Actor {
    pub user_id: Option<i64>,
    pub sender_chat_id: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reply {
    InChat {
        message_id: i64,
    },
    External {
        chat_id: Option<i64>,
        message_id: Option<i64>,
    },
}

#[derive(Clone, PartialEq, Eq)]
pub enum MessageContent {
    Present(String),
    Unavailable,
}

impl fmt::Debug for MessageContent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Present(_) => formatter.write_str("Present([redacted])"),
            Self::Unavailable => formatter.write_str("Unavailable"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelegramMessageEvent {
    pub account: String,
    pub source_update_id: i64,
    pub chat_id: i64,
    pub chat_kind: ChatKind,
    pub topic_id: Option<i64>,
    pub message_id: i64,
    pub operation: MessageOperation,
    pub actor: Option<Actor>,
    pub reply_to: Option<Reply>,
    pub occurred_at: Option<u64>,
    pub edited_at: Option<u64>,
    pub content: MessageContent,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NormalizeError {
    InvalidAccount,
    InvalidUpdate,
    AmbiguousMessage,
    InvalidMessage,
    InvalidChat,
}

/// Normalize a message update or return `None` for another update kind.
///
/// Unsupported updates still have a source ID and require a caller-selected
/// terminal or retryable disposition before the polling cursor may advance.
pub fn normalize_update(
    account: &str,
    update: &Value,
) -> Result<Option<TelegramMessageEvent>, NormalizeError> {
    let Some((source_update_id, message, operation, chat_id, chat_kind, topic_id)) =
        update_header(account, update)?
    else {
        return Ok(None);
    };
    let message_id = required_positive_id(message, "message_id")?;
    let user_id = optional_object_id(message, "from")?;
    if user_id.is_some_and(|id| id <= 0) {
        return Err(NormalizeError::InvalidMessage);
    }
    let sender_chat_id = optional_object_id(message, "sender_chat")?;
    let actor = if user_id.is_some() || sender_chat_id.is_some() {
        Some(Actor {
            user_id,
            sender_chat_id,
        })
    } else {
        None
    };
    let reply_to = match (
        message.get("reply_to_message"),
        message.get("external_reply"),
    ) {
        (Some(_), Some(_)) => return Err(NormalizeError::InvalidMessage),
        (Some(reply), None) => {
            if optional_object_id(reply, "chat")?.is_some_and(|id| id != chat_id) {
                return Err(NormalizeError::InvalidMessage);
            }
            Some(Reply::InChat {
                message_id: required_positive_id(reply, "message_id")?,
            })
        }
        (None, Some(reply)) => {
            if !reply.is_object() {
                return Err(NormalizeError::InvalidMessage);
            }
            Some(Reply::External {
                chat_id: optional_object_id(reply, "chat")?,
                message_id: optional_positive_id(reply, "message_id")?,
            })
        }
        (None, None) => None,
    };
    let content = match message.get("text") {
        None => MessageContent::Unavailable,
        Some(Value::String(text)) => MessageContent::Present(text.clone()),
        Some(_) => return Err(NormalizeError::InvalidMessage),
    };
    Ok(Some(TelegramMessageEvent {
        account: account.to_owned(),
        source_update_id,
        chat_id,
        chat_kind,
        topic_id,
        message_id,
        operation,
        actor,
        reply_to,
        occurred_at: optional_timestamp(message, "date")?,
        edited_at: optional_timestamp(message, "edit_date")?,
        content,
    }))
}

type UpdateHeader<'a> = (i64, &'a Value, MessageOperation, i64, ChatKind, Option<i64>);

pub(super) fn update_header<'a>(
    account: &str,
    update: &'a Value,
) -> Result<Option<UpdateHeader<'a>>, NormalizeError> {
    if !aelia_domain::valid_perception_id(account) {
        return Err(NormalizeError::InvalidAccount);
    }
    let id = update
        .get("update_id")
        .and_then(Value::as_i64)
        .filter(|id| *id > 0 && *id < i64::MAX)
        .ok_or(NormalizeError::InvalidUpdate)?;
    let (message, operation) = match (update.get("message"), update.get("edited_message")) {
        (Some(_), Some(_)) => return Err(NormalizeError::AmbiguousMessage),
        (Some(message), None) => (message, MessageOperation::Create),
        (None, Some(message)) => (message, MessageOperation::Edit),
        (None, None) => return Ok(None),
    };
    let chat = message.get("chat").ok_or(NormalizeError::InvalidChat)?;
    let chat_id = chat
        .get("id")
        .and_then(Value::as_i64)
        .filter(|id| *id != 0)
        .ok_or(NormalizeError::InvalidChat)?;
    let chat_kind = match chat.get("type").and_then(Value::as_str) {
        Some("private") => ChatKind::Private,
        Some("group") => ChatKind::Group,
        Some("supergroup") => ChatKind::Supergroup,
        Some("channel") => ChatKind::Channel,
        _ => return Err(NormalizeError::InvalidChat),
    };
    let topic_id = optional_positive_id(message, "message_thread_id")?;
    Ok(Some((id, message, operation, chat_id, chat_kind, topic_id)))
}

fn required_positive_id(value: &Value, field: &str) -> Result<i64, NormalizeError> {
    value
        .get(field)
        .and_then(Value::as_i64)
        .filter(|id| *id > 0)
        .ok_or(NormalizeError::InvalidMessage)
}

fn optional_positive_id(value: &Value, field: &str) -> Result<Option<i64>, NormalizeError> {
    match value.get(field) {
        None => Ok(None),
        Some(value) => value
            .as_i64()
            .filter(|id| *id > 0)
            .map(Some)
            .ok_or(NormalizeError::InvalidMessage),
    }
}

fn optional_object_id(value: &Value, field: &str) -> Result<Option<i64>, NormalizeError> {
    match value.get(field) {
        None => Ok(None),
        Some(value) => value
            .get("id")
            .and_then(Value::as_i64)
            .filter(|id| *id != 0)
            .map(Some)
            .ok_or(NormalizeError::InvalidMessage),
    }
}

fn optional_timestamp(value: &Value, field: &str) -> Result<Option<u64>, NormalizeError> {
    match value.get(field) {
        None => Ok(None),
        Some(value) => value
            .as_u64()
            .map(Some)
            .ok_or(NormalizeError::InvalidMessage),
    }
}

/// Six days leaves a conservative margin before Telegram's week-idle ID reset.
pub const IDLE_RESET_SECONDS: u64 = 6 * 24 * 60 * 60;
const MAX_BATCH_UPDATES: usize = 100;

/// Metadata only. `last_observed_at` is Unix seconds, not message event time.
///
/// A checkpoint is a candidate for a caller-owned durable transaction, not
/// evidence that it has been saved. Persist it only after the associated
/// terminal receipt and metadata checkpoint satisfy the application's policy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PollCheckpoint {
    pub account: String,
    pub epoch: u64,
    pub next_offset: Option<i64>,
    pub last_observed_at: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    /// A permitted terminal outcome, including policy-ignore or duplicate.
    Terminal,
    /// No acknowledgement: retryable admission or storage failure.
    Retryable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplayEvidence {
    /// Permitted metadata proves this update is new in the current epoch.
    New,
    /// Permitted metadata proves this update already reached a terminal outcome.
    AlreadyTerminal,
    /// No proof either way; do not process or acknowledge this update.
    Uncertain,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PendingAction {
    /// A terminal disposition is required before inspecting the next update.
    Process(i64),
    /// Retry the same ID, or abandon the remainder using `retry_from_prefix`.
    Retry(i64),
    /// Reconcile the earliest update against caller-owned permitted metadata.
    Reconcile(i64),
    Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PollError {
    InvalidAccount,
    InvalidCheckpoint,
    InvalidUpdateId,
    BatchTooLarge,
    BatchTooLargeBytes,
    NonMonotonic,
    UnexpectedOffset,
    PollInFlight,
    NoPollInFlight,
    PendingBatch,
    NoPendingUpdate,
    OutOfOrderCompletion,
    ReplayUnresolved,
    NotReconciling,
    EpochOverflow,
    ClockMovedBackwards,
    EpochBoundaryCrossed,
}

#[derive(Clone, Copy, Debug)]
struct InFlightPoll {
    offset: Option<i64>,
    started_at: u64,
}

/// In-memory, single-poller coordinator; the caller owns persistence and I/O.
///
/// A positive offset tells Telegram to confirm *all* updates below it. Callers
/// must not issue that poll until every terminal receipt in its prefix and the
/// returned checkpoint are safely recorded according to their policy. This
/// helper itself does not write, commit, deduplicate, authorize or send.
///
/// After startup with unknown/uncertain timing, or six idle days, `None` is
/// used (never a negative offset). Only the first returned update is considered
/// in that epoch; reconciliation must establish whether it is new or already
/// terminal before any further positive offset can be sent. The other returned
/// updates are not acknowledged and must be fetched again.
///
/// Telegram may have discarded pending updates during outages exceeding its
/// 24-hour retention. Volatile admission followed by acknowledgement can lose
/// payload on crash. No exactly-once, lossless-reset or crash-replay guarantee
/// follows from this state machine; duplicate and gap detection needs external
/// durable evidence. Group visibility is subject to Telegram bot privacy mode.
#[derive(Clone, Debug)]
pub struct PollingState {
    checkpoint: PollCheckpoint,
    reset_pending: bool,
    in_flight: Option<InFlightPoll>,
    pending: VecDeque<i64>,
    replay_unresolved: bool,
    last_clock: u64,
}

impl PollingState {
    /// Restore a verified checkpoint for one configured bot account.
    ///
    /// Pass `None`, or clear `last_observed_at` in the checkpoint, when the
    /// checkpoint or clock is uncertain. A future timestamp also forces reset.
    pub fn restore(
        checkpoint: Option<PollCheckpoint>,
        account: &str,
        now: u64,
    ) -> Result<Self, PollError> {
        if account.trim().is_empty() {
            return Err(PollError::InvalidAccount);
        }
        let checkpoint = checkpoint.unwrap_or_else(|| PollCheckpoint {
            account: account.to_owned(),
            epoch: 0,
            next_offset: None,
            last_observed_at: None,
        });
        if checkpoint.account != account || checkpoint.next_offset.is_some_and(|offset| offset <= 0)
        {
            return Err(PollError::InvalidCheckpoint);
        }
        let reset_pending = checkpoint.next_offset.is_none()
            || checkpoint
                .last_observed_at
                .and_then(|last| now.checked_sub(last))
                .is_none_or(|idle| idle >= IDLE_RESET_SECONDS);
        Ok(Self {
            checkpoint,
            reset_pending,
            in_flight: None,
            pending: VecDeque::new(),
            replay_unresolved: false,
            last_clock: now,
        })
    }

    /// Start one poll and return its offset. `None` means omit the parameter.
    ///
    /// The caller must durably checkpoint each terminal prefix before sending
    /// the returned offset. No second poll is allowed until completion/cancel.
    pub fn begin_poll(&mut self, now: u64) -> Result<Option<i64>, PollError> {
        if !self.pending.is_empty() {
            return Err(PollError::PendingBatch);
        }
        if self.in_flight.is_some() {
            return Err(PollError::PollInFlight);
        }
        if now < self.last_clock
            || self
                .checkpoint
                .last_observed_at
                .and_then(|last| now.checked_sub(last))
                .is_none_or(|idle| idle >= IDLE_RESET_SECONDS)
        {
            self.reset_pending = true;
        }
        self.last_clock = now;
        let offset = self.next_offset();
        self.in_flight = Some(InFlightPoll {
            offset,
            started_at: now,
        });
        Ok(offset)
    }

    /// Cancel a failed or timed-out poll without advancing any cursor.
    pub fn cancel_poll(&mut self) -> Result<(), PollError> {
        self.in_flight.take().ok_or(PollError::NoPollInFlight)?;
        Ok(())
    }

    /// Validate the complete response before accepting any of its updates.
    /// IDs are strictly increasing, not necessarily consecutive.
    pub fn receive_batch(
        &mut self,
        ids: &[i64],
        observed_at: u64,
    ) -> Result<PendingAction, PollError> {
        let poll = self.in_flight.ok_or(PollError::NoPollInFlight)?;
        if observed_at < poll.started_at || observed_at < self.last_clock {
            self.in_flight = None;
            self.reset_pending = true;
            self.last_clock = observed_at;
            return Err(PollError::ClockMovedBackwards);
        }
        if poll.offset.is_some()
            && self
                .checkpoint
                .last_observed_at
                .and_then(|last| observed_at.checked_sub(last))
                .is_none_or(|idle| idle >= IDLE_RESET_SECONDS)
        {
            self.in_flight = None;
            self.reset_pending = true;
            self.last_clock = observed_at;
            return Err(PollError::EpochBoundaryCrossed);
        }
        if ids.len() > MAX_BATCH_UPDATES {
            return Err(PollError::BatchTooLarge);
        }
        if ids.iter().any(|id| *id <= 0 || *id == i64::MAX) {
            return Err(PollError::InvalidUpdateId);
        }
        if ids.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(PollError::NonMonotonic);
        }
        if poll
            .offset
            .is_some_and(|offset| ids.first().is_some_and(|id| *id < offset))
        {
            return Err(PollError::UnexpectedOffset);
        }
        self.in_flight = None;
        self.last_clock = observed_at;
        if ids.is_empty() {
            return Ok(PendingAction::Done);
        }
        self.checkpoint.last_observed_at = Some(observed_at);
        if poll.offset.is_none() {
            self.pending.push_back(ids[0]);
            self.replay_unresolved = true;
            Ok(PendingAction::Reconcile(ids[0]))
        } else {
            self.pending.extend(ids.iter().copied());
            Ok(PendingAction::Process(ids[0]))
        }
    }

    /// Reconcile an omitted-offset replay before permitting its disposition.
    pub fn reconcile(
        &mut self,
        update_id: i64,
        evidence: ReplayEvidence,
    ) -> Result<PendingAction, PollError> {
        self.require_pending(update_id)?;
        if !self.replay_unresolved {
            return Err(PollError::NotReconciling);
        }
        match evidence {
            ReplayEvidence::Uncertain => Ok(PendingAction::Reconcile(update_id)),
            ReplayEvidence::New => {
                self.replay_unresolved = false;
                Ok(PendingAction::Process(update_id))
            }
            ReplayEvidence::AlreadyTerminal => self.advance_terminal(update_id),
        }
    }

    /// Record an admission outcome for exactly the first uncompleted update.
    /// `Terminal` must only be passed after the caller's required transaction
    /// commits; `Retryable` never advances the cursor.
    pub fn complete(
        &mut self,
        update_id: i64,
        disposition: Disposition,
    ) -> Result<PendingAction, PollError> {
        self.require_pending(update_id)?;
        if self.replay_unresolved {
            return Err(PollError::ReplayUnresolved);
        }
        match disposition {
            Disposition::Terminal => self.advance_terminal(update_id),
            Disposition::Retryable => Ok(PendingAction::Retry(update_id)),
        }
    }

    /// Abandon an uncompleted batch for a fresh poll from its terminal prefix.
    /// No abandoned update is acknowledged. Unresolved epoch replay remains
    /// in omitted-offset mode on the next request.
    pub fn retry_from_prefix(&mut self) -> Result<(), PollError> {
        if self.pending.is_empty() {
            return Err(PollError::NoPendingUpdate);
        }
        self.pending.clear();
        self.replay_unresolved = false;
        Ok(())
    }

    /// Current candidate offset; it is `None` during an epoch reset.
    pub fn pending_count(&self) -> usize {
        self.pending.len()
    }

    pub fn next_offset(&self) -> Option<i64> {
        if self.reset_pending {
            None
        } else {
            self.checkpoint.next_offset
        }
    }

    /// Return candidate metadata for caller-owned transactional persistence.
    /// A pending reset serializes with an omitted offset, so restart cannot
    /// accidentally reuse the preceding epoch's positive offset.
    pub(crate) fn terminal_candidate(
        &self,
        id: i64,
        reconcile: bool,
    ) -> Result<PollCheckpoint, PollError> {
        self.require_pending(id)?;
        if reconcile != self.replay_unresolved {
            return Err(PollError::ReplayUnresolved);
        }
        let mut checkpoint = self.checkpoint.clone();
        if self.reset_pending {
            checkpoint.epoch = checkpoint
                .epoch
                .checked_add(1)
                .ok_or(PollError::EpochOverflow)?;
        }
        checkpoint.next_offset = Some(id.checked_add(1).ok_or(PollError::InvalidUpdateId)?);
        Ok(checkpoint)
    }

    pub fn checkpoint(&self) -> PollCheckpoint {
        let mut checkpoint = self.checkpoint.clone();
        checkpoint.next_offset = self.next_offset();
        checkpoint
    }

    fn require_pending(&self, update_id: i64) -> Result<(), PollError> {
        match self.pending.front() {
            None => Err(PollError::NoPendingUpdate),
            Some(expected) if *expected != update_id => Err(PollError::OutOfOrderCompletion),
            Some(_) => Ok(()),
        }
    }

    fn advance_terminal(&mut self, update_id: i64) -> Result<PendingAction, PollError> {
        if self.reset_pending {
            self.checkpoint.epoch = self
                .checkpoint
                .epoch
                .checked_add(1)
                .ok_or(PollError::EpochOverflow)?;
            self.reset_pending = false;
        }
        // IDs were checked for overflow before admitting the batch.
        self.checkpoint.next_offset = Some(update_id + 1);
        self.pending.pop_front();
        self.replay_unresolved = false;
        Ok(self
            .pending
            .front()
            .copied()
            .map_or(PendingAction::Done, PendingAction::Process))
    }
}
