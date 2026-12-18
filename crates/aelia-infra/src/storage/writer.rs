use aelia_domain::{
    CanonicalCommand, CanonicalHead, CommitError, CommitOutcome, EntityId, StorageConfig,
};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc::{Receiver, SyncSender, TryRecvError, TrySendError, sync_channel},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use crate::storage::SqliteStore;

type Reply<T> = Receiver<Result<T, CommitError>>;

/// Poll interval for the writer thread while it waits for work. The std mpsc
/// channels cannot be waited on jointly without a `select`, so the writer
/// polls the control lane first (priority) and then the ordinary lane, with
/// a short sleep between empty polls. The interval bounds control-lane
/// pickup latency; at 100us it is far below any commit deadline while
/// keeping an idle writer's wakeups negligible.
const POLL_INTERVAL: Duration = Duration::from_micros(100);

enum Work {
    Commit(
        CanonicalCommand,
        SyncSender<Result<CommitOutcome, CommitError>>,
    ),
    Inspect(SyncSender<Result<CanonicalHead, CommitError>>),
}

/// Owns the only SQLite connection on a dedicated thread. Dropped replies do
/// not cancel submitted commands; retry with the original request key.
///
/// Two lanes feed the writer thread (G-C1): an ordinary lane capped at
/// `capacity - 1` outstanding commits, and a small reserved control lane
/// (capacity 1 outstanding) for control-class commits such as pause/revoke.
/// The writer thread always drains the control lane before the ordinary
/// lane, so a control commit completes behind at most one in-flight commit
/// instead of waiting behind the whole ordinary queue. The control lane is
/// deliberately not counted against the ordinary limit and is not a
/// high-throughput path: it exists to guarantee control latency under
/// saturation, bounded by its single slot.
pub struct CanonicalWriter {
    queue: Option<SyncSender<Work>>,
    control_queue: Option<SyncSender<Work>>,
    thread: Option<JoinHandle<()>>,
    ordinary_work: Arc<AtomicUsize>,
    ordinary_limit: usize,
    control_work: Arc<AtomicUsize>,
}

impl CanonicalWriter {
    pub fn start(dir: &Path, entity: &EntityId, capacity: usize) -> Result<Self, CommitError> {
        Self::start_with_storage(dir, entity, capacity, StorageConfig::default())
    }

    pub fn start_with_storage(
        dir: &Path,
        entity: &EntityId,
        capacity: usize,
        limits: StorageConfig,
    ) -> Result<Self, CommitError> {
        if capacity < 2 {
            return Err(CommitError::InvalidInput);
        }
        let (queue, requests) = sync_channel(capacity);
        // Reserved control lane: one outstanding control commit. A second
        // concurrent control submit is rejected `Busy` rather than queued
        // behind ordinary work; callers retry with the same request key.
        let (control_queue, control_requests) = sync_channel(1);
        let (ready, readiness) = sync_channel(1);
        let ordinary_work = Arc::new(AtomicUsize::new(0));
        let control_work = Arc::new(AtomicUsize::new(0));
        let outstanding = Arc::clone(&ordinary_work);
        let control_outstanding = Arc::clone(&control_work);
        let dir = dir.to_owned();
        let entity = entity.clone();
        let thread = thread::Builder::new()
            .name("aelia-sqlite-writer".into())
            .spawn(move || {
                let mut store = match SqliteStore::open_with_storage(&dir, &entity, limits) {
                    Ok(store) => store,
                    Err(error) => {
                        let _ = ready.send(Err(error));
                        return;
                    }
                };
                if ready.send(Ok(())).is_err() {
                    return;
                }
                // Drain loop: control lane first (priority), then ordinary.
                // Neither lane is ever waited on while the other may hold
                // work, so polling with a short sleep replaces a `select`.
                // Exit when both senders are dropped and both lanes empty:
                // submitted work is always drained before the thread ends.
                loop {
                    // The `from_control` flag records which lane accepted
                    // each commit so exactly that lane's outstanding counter
                    // is decremented after processing.
                    let picked = match control_requests.try_recv() {
                        Ok(work) => Some((work, true)),
                        Err(TryRecvError::Empty) => match requests.try_recv() {
                            Ok(work) => Some((work, false)),
                            Err(TryRecvError::Empty) => None,
                            Err(TryRecvError::Disconnected) => match control_requests.try_recv() {
                                Ok(work) => Some((work, true)),
                                Err(TryRecvError::Empty) => None,
                                Err(TryRecvError::Disconnected) => break,
                            },
                        },
                        Err(TryRecvError::Disconnected) => match requests.try_recv() {
                            Ok(work) => Some((work, false)),
                            Err(TryRecvError::Empty) => None,
                            Err(TryRecvError::Disconnected) => break,
                        },
                    };
                    let Some((work, from_control)) = picked else {
                        thread::sleep(POLL_INTERVAL);
                        continue;
                    };
                    match work {
                        Work::Commit(command, reply) => {
                            let result = if from_control {
                                store.commit_control(&command)
                            } else {
                                store.commit(&command)
                            };
                            // Release exactly the accepting lane's slot.
                            // `fetch_update` with `checked_sub` keeps a
                            // counter at 0 instead of underflowing if the
                            // bookkeeping ever disagrees with the lanes.
                            if from_control {
                                let _ = control_outstanding.fetch_update(
                                    Ordering::AcqRel,
                                    Ordering::Acquire,
                                    |count| count.checked_sub(1),
                                );
                            } else {
                                let _ = outstanding.fetch_update(
                                    Ordering::AcqRel,
                                    Ordering::Acquire,
                                    |count| count.checked_sub(1),
                                );
                            }
                            // One-slot completion channels never block the writer.
                            let _ = reply.send(result);
                        }
                        Work::Inspect(reply) => {
                            let _ = reply.send(store.head());
                        }
                    }
                }
            })
            .map_err(|_| CommitError::Unavailable)?;
        readiness.recv().map_err(|_| CommitError::Unavailable)??;
        Ok(Self {
            queue: Some(queue),
            control_queue: Some(control_queue),
            thread: Some(thread),
            ordinary_work,
            ordinary_limit: capacity - 1,
            control_work,
        })
    }

    pub fn submit(&self, command: CanonicalCommand) -> Result<Reply<CommitOutcome>, CommitError> {
        self.ordinary_work
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                (count < self.ordinary_limit).then_some(count + 1)
            })
            .map_err(|_| CommitError::Busy)?;
        let (reply, receiver) = sync_channel(1);
        if let Err(error) = self.enqueue(&self.queue, Work::Commit(command, reply)) {
            self.ordinary_work.fetch_sub(1, Ordering::AcqRel);
            return Err(error);
        }
        Ok(receiver)
    }

    /// Submit a control-class commit (pause/revoke/receipt bookkeeping) on
    /// the reserved lane. Succeeds while no other control commit is
    /// outstanding even when the ordinary lane is saturated; a second
    /// concurrent control submit is rejected `Busy` (retry with the same
    /// request key). The writer processes it ahead of queued ordinary work.
    pub fn submit_control(
        &self,
        command: CanonicalCommand,
    ) -> Result<Reply<CommitOutcome>, CommitError> {
        self.control_work
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                (count < 1).then_some(count + 1)
            })
            .map_err(|_| CommitError::Busy)?;
        let (reply, receiver) = sync_channel(1);
        if let Err(error) = self.enqueue(&self.control_queue, Work::Commit(command, reply)) {
            self.control_work.fetch_sub(1, Ordering::AcqRel);
            return Err(error);
        }
        Ok(receiver)
    }

    pub fn inspect(&self) -> Result<Reply<CanonicalHead>, CommitError> {
        let (reply, receiver) = sync_channel(1);
        self.enqueue(&self.queue, Work::Inspect(reply))?;
        Ok(receiver)
    }

    fn enqueue(&self, lane: &Option<SyncSender<Work>>, work: Work) -> Result<(), CommitError> {
        lane.as_ref()
            .ok_or(CommitError::Unavailable)?
            .try_send(work)
            .map_err(|error| match error {
                TrySendError::Full(_) => CommitError::Busy,
                TrySendError::Disconnected(_) => CommitError::Unavailable,
            })
    }
}

impl Drop for CanonicalWriter {
    fn drop(&mut self) {
        self.queue.take();
        self.control_queue.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
