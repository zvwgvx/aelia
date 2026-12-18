use super::*;

pub(super) struct MemoryLane {
    binding: aelia_domain::MemoryBinding,
    work: SyncSender<MemoryWork>,
    receipts: Receiver<MemoryCompletion>,
    _thread: JoinHandle<()>,
    pending: Option<MemoryCompletion>,
    pub(super) busy: bool,
    pub(super) ready: bool,
    next_claim: Instant,
    next_settlement: Instant,
}

impl<E: EnginePort> PerceptionGateway<E> {
    pub fn register_local_memory_reads(
        &mut self,
        binding: aelia_domain::MemoryBinding,
        budget: aelia_domain::MemoryReadBudget,
        backend: impl aelia_core::ports::memory::MemoryKernel + Send + 'static,
    ) -> Result<(), IngressError> {
        if self.memory_reads.is_some() || !budget.is_valid() {
            return Err(IngressError::Invalid);
        }
        self.controller
            .store()
            .validate_provider_binding(&binding)?;
        if binding.conversation.is_some() {
            return Err(IngressError::Invalid);
        }
        let lane = CognitionMemory::start(binding.clone(), budget, backend)?;
        self.controller.attach_memory_read_binding(binding)?;
        self.memory_reads = Some(lane);
        Ok(())
    }

    pub fn register_memory_worker<W: MemoryDispatch + Send + 'static>(
        &mut self,
        binding: aelia_domain::MemoryBinding,
        worker: W,
    ) -> Result<(), IngressError> {
        if self.memory.is_some() {
            return Err(IngressError::Invalid);
        }
        self.controller
            .store()
            .validate_provider_binding(&binding)
            .map_err(IngressError::from)?;
        let (work, jobs) = mpsc::sync_channel(1);
        let (completions, receipts) = mpsc::sync_channel(1);
        let thread = thread::Builder::new()
            .name("aelia-memory-outbox".into())
            .spawn(move || {
                while let Ok(job) = jobs.recv() {
                    if completions.send(worker.dispatch_job(job)).is_err() {
                        break;
                    }
                }
            })
            .map_err(|_| IngressError::Unavailable)?;
        self.memory = Some(MemoryLane {
            binding,
            work,
            receipts,
            _thread: thread,
            pending: None,
            busy: false,
            ready: true,
            next_claim: Instant::now(),
            next_settlement: Instant::now(),
        });
        Ok(())
    }
    pub(super) fn service_memory(&mut self, now: u64, may_claim: bool, report: &mut ExitReport) {
        let Some(lane) = &mut self.memory else {
            return;
        };
        if lane.pending.is_none() && lane.busy && lane.ready {
            match lane.receipts.try_recv() {
                Ok(completion) => lane.pending = Some(completion),
                Err(TryRecvError::Disconnected) => {
                    lane.ready = false;
                    report.memory_errors += 1;
                }
                Err(TryRecvError::Empty) => {}
            }
        }
        if let Some(completion) = lane.pending.as_ref()
            && Instant::now() >= lane.next_settlement
        {
            match self.controller.settle_memory_work(completion, now) {
                Ok(()) => {
                    lane.pending = None;
                    lane.busy = false;
                    report.memory_settled += 1;
                }
                Err(aelia_domain::CommitError::Busy) => {
                    lane.next_settlement = Instant::now() + Duration::from_millis(20);
                }
                Err(aelia_domain::CommitError::RevisionConflict { .. }) => {
                    lane.pending = None;
                    lane.busy = false;
                    lane.ready = false;
                    report.memory_errors += 1;
                }
                Err(_) => {
                    lane.pending = None;
                    lane.ready = false;
                    report.memory_errors += 1;
                }
            }
        }
        if !may_claim || lane.busy || !lane.ready || Instant::now() < lane.next_claim {
            return;
        }
        lane.next_claim = Instant::now() + Duration::from_millis(50);
        match self.controller.claim_memory_work(&lane.binding, now) {
            Ok(Some(work)) => {
                lane.busy = true;
                if lane.work.try_send(work).is_err() {
                    lane.ready = false;
                    report.memory_errors += 1;
                }
            }
            Ok(None) | Err(aelia_domain::CommitError::Busy) => {}
            Err(_) => {
                lane.ready = false;
                report.memory_errors += 1;
            }
        }
    }
}
