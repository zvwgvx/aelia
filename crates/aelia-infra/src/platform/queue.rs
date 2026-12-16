use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TryRecvError, TrySendError},
};
use std::time::Duration;

pub struct AdmissionQueue<T>(std::marker::PhantomData<T>);

pub(super) fn value_weight(value: &serde_json::Value, depth: usize) -> Option<usize> {
    use serde_json::Value;
    if depth > 64 {
        return None;
    }
    let base = size_of::<Value>();
    match value {
        Value::String(text) => Some(base.saturating_add(text.capacity())),
        Value::Array(values) => values.iter().try_fold(base, |size, value| {
            value_weight(value, depth + 1).map(|weight| size.saturating_add(weight))
        }),
        Value::Object(values) => values.iter().try_fold(base, |size, (key, value)| {
            value_weight(value, depth + 1)
                .map(|weight| size.saturating_add(key.capacity()).saturating_add(weight))
        }),
        _ => Some(base),
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum EnqueueError<T> {
    Full(T),
    Disconnected(T),
}

impl<T> EnqueueError<T> {
    pub fn into_inner(self) -> T {
        match self {
            Self::Full(value) | Self::Disconnected(value) => value,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct InvalidCapacity;

struct Budget<T> {
    used: AtomicUsize,
    limit: usize,
    weight: fn(&T) -> usize,
}

struct Queued<T> {
    value: Option<T>,
    bytes: usize,
    budget: Arc<Budget<T>>,
}

impl<T> Queued<T> {
    fn take(mut self) -> T {
        self.value.take().expect("queued value")
    }
}

impl<T> Drop for Queued<T> {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

pub struct AdmissionSender<T> {
    sender: SyncSender<Queued<T>>,
    budget: Arc<Budget<T>>,
}

impl<T> Clone for AdmissionSender<T> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            budget: Arc::clone(&self.budget),
        }
    }
}

impl<T> AdmissionSender<T> {
    pub fn try_send(&self, value: T) -> Result<(), EnqueueError<T>> {
        let bytes = (self.budget.weight)(&value);
        if self
            .budget
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes)
                    .filter(|next| *next <= self.budget.limit)
            })
            .is_err()
        {
            return Err(EnqueueError::Full(value));
        }
        self.sender
            .try_send(Queued {
                value: Some(value),
                bytes,
                budget: Arc::clone(&self.budget),
            })
            .map_err(|error| match error {
                TrySendError::Full(value) => EnqueueError::Full(value.take()),
                TrySendError::Disconnected(value) => EnqueueError::Disconnected(value.take()),
            })
    }
}

pub struct AdmissionReceiver<T>(Receiver<Queued<T>>, Arc<Budget<T>>);

impl<T> AdmissionReceiver<T> {
    pub fn queued_bytes(&self) -> usize {
        self.1.used.load(Ordering::Acquire)
    }

    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        self.0.try_recv().map(Queued::take)
    }

    pub fn recv_timeout(&self, timeout: Duration) -> Result<T, RecvTimeoutError> {
        self.0.recv_timeout(timeout).map(Queued::take)
    }
}

impl<T> AdmissionQueue<T> {
    pub fn bounded(
        capacity: usize,
    ) -> Result<(AdmissionSender<T>, AdmissionReceiver<T>), InvalidCapacity> {
        Self::bounded_bytes(capacity, usize::MAX, |_| 0)
    }

    pub fn bounded_bytes(
        capacity: usize,
        bytes: usize,
        weight: fn(&T) -> usize,
    ) -> Result<(AdmissionSender<T>, AdmissionReceiver<T>), InvalidCapacity> {
        if capacity == 0 || bytes == 0 {
            return Err(InvalidCapacity);
        }
        let (sender, receiver) = mpsc::sync_channel(capacity);
        let budget = Arc::new(Budget {
            used: AtomicUsize::new(0),
            limit: bytes,
            weight,
        });
        Ok((
            AdmissionSender {
                sender,
                budget: Arc::clone(&budget),
            },
            AdmissionReceiver(receiver, budget),
        ))
    }
}
