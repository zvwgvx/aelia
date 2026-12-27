use std::{
    num::NonZeroU64,
    sync::{
        Arc, Mutex, TryLockError,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use aelia_core::observability::{
    RuntimeStatus,
    telemetry::{
        CapacityError, CursorState, StageOutcome, TelemetryBuffer, TelemetryEvent, TelemetryRecord,
        TelemetryStage,
    },
};

use crate::storage::ParticipationTiming;

#[derive(Clone)]
pub struct RuntimeTelemetry(Arc<Shared>);

struct Shared {
    ring: Mutex<TelemetryBuffer>,
    unavailable_events: AtomicU64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuntimeTelemetryReadError {
    Busy,
    Unavailable,
}

#[derive(Debug)]
pub struct RuntimeTelemetryPage {
    pub cursor_state: CursorState,
    pub next_cursor: u64,
    pub latest_sequence: u64,
    pub unavailable_events: u64,
    pub records: Vec<TelemetryRecord>,
}

impl RuntimeTelemetry {
    pub fn with_capacity(capacity: usize) -> Result<Self, CapacityError> {
        Ok(Self(Arc::new(Shared {
            ring: Mutex::new(TelemetryBuffer::with_capacity(capacity)?),
            unavailable_events: AtomicU64::new(0),
        })))
    }

    pub fn try_page(
        &self,
        after: u64,
        limit: usize,
    ) -> Result<RuntimeTelemetryPage, RuntimeTelemetryReadError> {
        let ring = self.0.ring.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => RuntimeTelemetryReadError::Busy,
            TryLockError::Poisoned(_) => RuntimeTelemetryReadError::Unavailable,
        })?;
        let page = ring.page_after(after, limit.min(256));
        Ok(RuntimeTelemetryPage {
            cursor_state: page.cursor_state,
            next_cursor: page.next_cursor,
            latest_sequence: page.latest_sequence,
            unavailable_events: self.0.unavailable_events.load(Ordering::Relaxed),
            records: page.records.copied().collect(),
        })
    }

    fn record<const N: usize>(&self, events: [TelemetryEvent; N]) {
        let missed = if let Ok(mut ring) = self.0.ring.try_lock() {
            events
                .into_iter()
                .filter(|event| ring.record(*event).is_none())
                .count()
        } else {
            N
        };
        if missed != 0 {
            let _ = self.0.unavailable_events.fetch_update(
                Ordering::Relaxed,
                Ordering::Relaxed,
                |count| Some(count.saturating_add(missed as u64)),
            );
        }
    }

    pub fn observed_status(&self, status: &RuntimeStatus) {
        self.record([TelemetryEvent::from(status)]);
    }

    pub fn observed_ingress(
        &self,
        queue: Duration,
        coordinator: Duration,
        transaction: Option<ParticipationTiming>,
    ) {
        use TelemetryStage as S;
        self.record([
            measured(S::IngressQueue, Some(queue), None),
            measured(S::Coordinator, Some(coordinator), None),
            measured(
                S::StorageWriterWait,
                transaction.map(|t| t.writer_wait),
                None,
            ),
            measured(
                S::StorageTransaction,
                transaction.map(|t| t.transaction),
                None,
            ),
            measured(S::StorageCommit, transaction.map(|t| t.commit), None),
        ]);
    }

    pub fn observed_telegram_prefix(
        &self,
        coordinator: Duration,
        transaction: ParticipationTiming,
    ) {
        use TelemetryStage as S;
        self.record([
            measured(S::TelegramPrefixCoordinator, Some(coordinator), None),
            measured(
                S::TelegramPrefixWriterWait,
                Some(transaction.writer_wait),
                None,
            ),
            measured(
                S::TelegramPrefixTransaction,
                Some(transaction.transaction),
                None,
            ),
            measured(S::TelegramPrefixCommit, Some(transaction.commit), None),
        ]);
    }

    pub(crate) fn observed_gateway(
        &self,
        number: u64,
        dispatch_ms: Option<u128>,
        headers_ms: Option<u128>,
        elapsed: Duration,
        terminal: &'static str,
    ) {
        use TelemetryStage as S;
        let trace_id = NonZeroU64::new(number);
        let from_ms = |ms: Option<u128>| {
            ms.and_then(|v| u64::try_from(v).ok())
                .map(Duration::from_millis)
        };
        let outcome = match terminal {
            "ok" | "ok_without_done" => StageOutcome::Completed,
            "invalid_request"
            | "unsupported_capability"
            | "disclosure_not_allowed"
            | "unconfigured_route"
            | "authentication"
            | "busy"
            | "rate_limited"
            | "provider_refusal"
            | "provider_rejected"
            | "invalid_response"
            | "cancelled_before_dispatch" => StageOutcome::Failed,
            _ => StageOutcome::Unknown,
        };
        self.record([
            measured(S::ProviderDispatch, from_ms(dispatch_ms), trace_id),
            measured(S::ProviderHeaders, from_ms(headers_ms), trace_id),
            TelemetryEvent::Stage {
                stage: S::ProviderTotal,
                elapsed: Some(elapsed),
                outcome,
                trace_id,
            },
        ]);
    }
}

fn measured(
    stage: TelemetryStage,
    elapsed: Option<Duration>,
    trace_id: Option<NonZeroU64>,
) -> TelemetryEvent {
    TelemetryEvent::Stage {
        stage,
        elapsed,
        trace_id,
        outcome: if elapsed.is_some() {
            StageOutcome::Completed
        } else {
            StageOutcome::Unknown
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefix_is_one_sample_per_stage_and_never_emits_queue_wait() {
        let feed = RuntimeTelemetry::with_capacity(10).unwrap();
        let t = Duration::from_micros(1);
        feed.observed_telegram_prefix(
            t * 7,
            ParticipationTiming {
                writer_wait: t,
                transaction: t * 2,
                commit: t * 3,
            },
        );
        let page = feed.try_page(0, 20).unwrap();
        let stages: Vec<_> = page
            .records
            .iter()
            .map(|r| match r.event {
                TelemetryEvent::Stage {
                    stage,
                    elapsed,
                    trace_id,
                    ..
                } => (stage, elapsed, trace_id),
                _ => panic!(),
            })
            .collect();
        use TelemetryStage as S;
        assert_eq!(
            stages,
            vec![
                (S::TelegramPrefixCoordinator, Some(t * 7), None),
                (S::TelegramPrefixWriterWait, Some(t), None),
                (S::TelegramPrefixTransaction, Some(t * 2), None),
                (S::TelegramPrefixCommit, Some(t * 3), None)
            ]
        );
    }

    #[test]
    fn missing_measurements_and_uncertain_gateway_remain_unknown() {
        let feed = RuntimeTelemetry::with_capacity(16).unwrap();
        let t = Duration::from_millis(17);
        feed.observed_ingress(t, t * 2, None);
        feed.observed_gateway(9, Some(3), None, t, "client_cancelled_may_have_executed");
        let page = feed.try_page(0, 16).unwrap();
        let values: Vec<_> = page
            .records
            .iter()
            .map(|r| match r.event {
                TelemetryEvent::Stage {
                    stage,
                    elapsed,
                    outcome,
                    ..
                } => (stage, elapsed, outcome),
                _ => panic!(),
            })
            .collect();
        use StageOutcome as O;
        use TelemetryStage as S;
        assert_eq!(values[2], (S::StorageWriterWait, None, O::Unknown));
        assert_eq!(
            values[5],
            (
                S::ProviderDispatch,
                Some(Duration::from_millis(3)),
                O::Completed
            )
        );
        assert_eq!(values[6], (S::ProviderHeaders, None, O::Unknown));
        assert_eq!(values[7], (S::ProviderTotal, Some(t), O::Unknown));
    }

    #[test]
    fn contention_and_eviction_are_distinct() {
        let feed = RuntimeTelemetry::with_capacity(2).unwrap();
        let t = Duration::ZERO;
        let guard = feed.0.ring.lock().unwrap();
        feed.observed_gateway(1, None, None, t, "ok");
        assert!(matches!(
            feed.try_page(0, 3),
            Err(RuntimeTelemetryReadError::Busy)
        ));
        drop(guard);
        feed.observed_gateway(2, None, None, t, "ok");
        let page = feed.try_page(0, 3).unwrap();
        assert_eq!(page.unavailable_events, 3);
        assert_eq!(page.cursor_state, CursorState::Evicted { missed: 1 });
        assert_eq!(page.records.len(), 2);
    }
}
