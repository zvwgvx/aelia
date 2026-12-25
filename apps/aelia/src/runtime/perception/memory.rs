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
        if self.memory_backends.len() >= aelia_domain::HindsightRouteConfig::MAX_BANKS
            || !budget.is_valid()
        {
            return Err(IngressError::Invalid);
        }
        self.controller
            .attach_memory_read_binding(binding.clone())
            .map_err(IngressError::from)?;
        self.memory_backends
            .push((binding, budget, Box::new(backend)));
        Ok(())
    }

    pub fn register_memory_worker<W: MemoryDispatch + Send + 'static>(
        &mut self,
        binding: aelia_domain::MemoryBinding,
        worker: W,
    ) -> Result<(), IngressError> {
        if self.memory.len() >= aelia_domain::HindsightRouteConfig::MAX_BANKS
            || self.memory.iter().any(|lane| {
                lane.binding.bank == binding.bank
                    || lane.binding.conversation == binding.conversation
            })
        {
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
        self.memory.push(MemoryLane {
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
        if let Some(lane) = self.memory.iter_mut().find(|lane| lane.busy && lane.ready) {
            lane.settle(&mut self.controller, now, report);
        }
        if !may_claim || self.memory.iter().any(|lane| lane.busy && lane.ready) {
            return;
        }
        for _ in 0..self.memory.len() {
            let index = self.next_memory_lane;
            self.next_memory_lane = (index + 1) % self.memory.len();
            if self.memory[index].claim(&mut self.controller, now, report) {
                break;
            }
        }
    }
}

impl MemoryLane {
    fn settle<E: EnginePort>(
        &mut self,
        controller: &mut Controller<E>,
        now: u64,
        report: &mut ExitReport,
    ) {
        let lane = self;
        if lane.pending.is_none() {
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
            match controller.settle_memory_work(completion, now) {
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
    }

    fn claim<E: EnginePort>(
        &mut self,
        controller: &mut Controller<E>,
        now: u64,
        report: &mut ExitReport,
    ) -> bool {
        if self.busy || !self.ready || Instant::now() < self.next_claim {
            return false;
        }
        self.next_claim = Instant::now() + Duration::from_millis(50);
        match controller.claim_memory_work(&self.binding, now) {
            Ok(Some(work)) => {
                if self.work.try_send(work).is_ok() {
                    self.busy = true;
                    return true;
                }
                self.ready = false;
                report.memory_errors += 1;
            }
            Ok(None) | Err(aelia_domain::CommitError::Busy) => {}
            Err(_) => {
                self.ready = false;
                report.memory_errors += 1;
            }
        }
        false
    }
}
