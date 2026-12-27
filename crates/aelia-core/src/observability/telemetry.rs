use super::{EngineUsageMetrics, RuntimeStatus, StorageMetrics};
use crate::lifecycle::LifecycleState;
use std::collections::{VecDeque, vec_deque};
use std::num::NonZeroU64;
use std::time::{Duration, SystemTime};

pub const MAX_RETAINED_EVENTS: usize = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TelemetryStage {
    IngressQueue,
    Coordinator,
    StorageWriterWait,
    StorageTransaction,
    StorageCommit,
    TelegramPrefixCoordinator,
    TelegramPrefixWriterWait,
    TelegramPrefixTransaction,
    TelegramPrefixCommit,
    ProviderDispatch,
    ProviderHeaders,
    ProviderTotal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StageOutcome {
    Completed,
    Failed,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TelemetryLevel {
    Info,
    Ok,
    Warning,
    Failed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StatusSample {
    pub lifecycle: LifecycleState,
    pub local_admission: bool,
    pub reasoning_admission: bool,
    pub queued_platform_bytes: usize,
    pub platform_terminal: u64,
    pub platform_refused: u64,
    pub local_accepted: u64,
    pub local_refused: u64,
    pub replies_inflight: usize,
    pub reply_failures: u64,
    pub engine_inflight: bool,
    pub memory_inflight: bool,
    pub memory_settled: u64,
    pub memory_errors: u64,
    pub pending_jobs: Option<u64>,
    pub storage: Option<StorageMetrics>,
    pub engine_usage: Option<EngineUsageMetrics>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TelemetryEvent {
    Status(StatusSample),
    Stage {
        stage: TelemetryStage,
        elapsed: Option<Duration>,
        outcome: StageOutcome,
        trace_id: Option<NonZeroU64>,
    },
}

impl TelemetryEvent {
    pub fn level(&self) -> TelemetryLevel {
        match self {
            Self::Status(sample) => match sample.lifecycle {
                LifecycleState::Ready => TelemetryLevel::Ok,
                LifecycleState::Degraded => TelemetryLevel::Warning,
                _ => TelemetryLevel::Info,
            },
            Self::Stage { outcome, .. } => match outcome {
                StageOutcome::Completed => TelemetryLevel::Ok,
                StageOutcome::Failed => TelemetryLevel::Failed,
                StageOutcome::Unknown => TelemetryLevel::Info,
            },
        }
    }
}

impl From<&RuntimeStatus> for TelemetryEvent {
    fn from(status: &RuntimeStatus) -> Self {
        Self::Status(StatusSample {
            lifecycle: status.lifecycle,
            local_admission: status.local_admission,
            reasoning_admission: status.reasoning_admission,
            queued_platform_bytes: status.queued_platform_bytes,
            platform_terminal: status.platform_terminal,
            platform_refused: status.platform_refused,
            local_accepted: status.local_accepted,
            local_refused: status.local_refused,
            replies_inflight: status.replies_inflight,
            reply_failures: status.reply_failures,
            engine_inflight: status.engine_inflight,
            memory_inflight: status.memory_inflight,
            memory_settled: status.memory_settled,
            memory_errors: status.memory_errors,
            pending_jobs: status.canonical.map(|metrics| metrics.pending_jobs),
            storage: status.storage,
            engine_usage: status.engine_usage,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TelemetryRecord {
    pub sequence: u64,
    pub recorded_at: SystemTime,
    pub event: TelemetryEvent,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CursorState {
    Current,
    Evicted { missed: u64 },
    Ahead,
}

#[derive(Debug)]
pub struct TelemetryPage<'a> {
    pub cursor_state: CursorState,
    pub next_cursor: u64,
    pub latest_sequence: u64,
    pub records: vec_deque::Iter<'a, TelemetryRecord>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CapacityError;

#[derive(Debug)]
pub struct TelemetryBuffer {
    capacity: usize,
    latest: u64,
    records: VecDeque<TelemetryRecord>,
}

impl TelemetryBuffer {
    pub fn with_capacity(capacity: usize) -> Result<Self, CapacityError> {
        if !(1..=MAX_RETAINED_EVENTS).contains(&capacity) {
            return Err(CapacityError);
        }
        Ok(Self {
            capacity,
            latest: 0,
            records: VecDeque::with_capacity(capacity),
        })
    }

    pub fn record(&mut self, event: TelemetryEvent) -> Option<u64> {
        let sequence = self.latest.checked_add(1)?;
        if self.records.len() == self.capacity {
            self.records.pop_front();
        }
        self.records.push_back(TelemetryRecord {
            sequence,
            recorded_at: SystemTime::now(),
            event,
        });
        self.latest = sequence;
        Some(sequence)
    }

    pub fn page_after(&self, after: u64, limit: usize) -> TelemetryPage<'_> {
        let len = self.records.len();
        let floor = self.latest - len as u64;
        let (cursor_state, start) = if after > self.latest {
            (CursorState::Ahead, len)
        } else if after < floor {
            (
                CursorState::Evicted {
                    missed: floor - after,
                },
                0,
            )
        } else {
            (CursorState::Current, (after - floor) as usize)
        };
        let end = start + limit.min(len - start);
        TelemetryPage {
            cursor_state,
            next_cursor: floor + end as u64,
            latest_sequence: self.latest,
            records: self.records.range(start..end),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stage(elapsed: Option<Duration>) -> TelemetryEvent {
        TelemetryEvent::Stage {
            stage: TelemetryStage::StorageCommit,
            outcome: StageOutcome::Unknown,
            trace_id: None,
            elapsed,
        }
    }

    #[test]
    fn bounded_buffer_reports_loss_and_pages_without_duplicates() {
        assert!(TelemetryBuffer::with_capacity(0).is_err());
        assert!(TelemetryBuffer::with_capacity(MAX_RETAINED_EVENTS + 1).is_err());
        let mut buffer = TelemetryBuffer::with_capacity(2).unwrap();
        let none = stage(None);
        let zero = stage(Some(Duration::ZERO));
        for (index, event) in [none, none, zero].into_iter().enumerate() {
            assert_eq!(buffer.record(event), Some(index as u64 + 1));
        }
        let mut page = buffer.page_after(0, 1);
        assert_eq!(page.cursor_state, CursorState::Evicted { missed: 1 });
        assert_eq!(page.latest_sequence, 3);
        assert_eq!(page.records.next().unwrap().event, none);
        let next = buffer.page_after(page.next_cursor, usize::MAX);
        assert_eq!(next.cursor_state, CursorState::Current);
        assert_eq!(
            next.records.map(|entry| entry.event).collect::<Vec<_>>(),
            [zero]
        );
        assert!(
            buffer
                .page_after(next.next_cursor, 10)
                .records
                .next()
                .is_none()
        );
    }

    #[test]
    fn empty_future_and_zero_limit_are_explicit() {
        let mut buffer = TelemetryBuffer::with_capacity(1).unwrap();
        let page = buffer.page_after(0, 5);
        assert_eq!(page.cursor_state, CursorState::Current);
        assert_eq!(page.records.len(), 0);
        let ahead = buffer.page_after(9, 1);
        assert_eq!(ahead.cursor_state, CursorState::Ahead);
        assert_eq!(ahead.next_cursor, 0);
        buffer.record(stage(None)).unwrap();
        let empty = buffer.page_after(0, 0);
        assert_eq!(empty.records.len(), 0);
        assert_eq!(empty.next_cursor, 0);
        assert_eq!(empty.latest_sequence, 1);
    }

    #[test]
    fn actual_status_projection_keeps_missing_data_absent() {
        let status = RuntimeStatus {
            lifecycle: LifecycleState::Degraded,
            local_admission: true,
            reasoning_admission: false,
            canonical: None,
            storage: None,
            engine_usage: None,
            memory: None,
            cognition: None,
            last_decision: None,
            goal_review_due: None,
            queued_platform_bytes: 91,
            platform_terminal: 7,
            platform_refused: 5,
            local_accepted: 2,
            local_refused: 3,
            replies_inflight: 1,
            reply_failures: 11,
            engine_inflight: true,
            engine_active_task: None,
            memory_inflight: false,
            memory_settled: 4,
            memory_errors: 6,
        };
        let TelemetryEvent::Status(sample) = TelemetryEvent::from(&status) else {
            unreachable!()
        };
        assert_eq!(sample.lifecycle, LifecycleState::Degraded);
        assert_eq!(sample.queued_platform_bytes, 91);
        assert_eq!(sample.reply_failures, 11);
        assert_eq!(sample.pending_jobs, None);
        assert_eq!(sample.storage, None);
        assert_eq!(sample.engine_usage, None);
        assert!(sample.engine_inflight && !sample.memory_inflight);
    }
}
