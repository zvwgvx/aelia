use super::*;

struct ReplyWork {
    claim: DispatchClaim,
    text: &'static str,
}
pub(super) struct ReplyLane {
    work: SyncSender<ReplyWork>,
    receipts: Receiver<(DispatchClaim, PlatformReceipt)>,
    _worker: JoinHandle<()>,
    pub(super) busy: bool,
    pub(super) pending_receipt: Option<(DispatchClaim, PlatformReceipt)>,
}

impl<E: EnginePort> PerceptionGateway<E> {
    pub fn register_reply_worker<S: PlatformSender + Send + 'static>(
        &mut self,
        input: &PlatformIngress,
        mut sender: S,
    ) -> Result<(), IngressError> {
        if !Arc::ptr_eq(&input.open, &self.admission_open)
            || self
                .replies
                .iter()
                .any(|(account, _)| account == &input.account)
            || !self.policy.adapters.iter().any(|adapter| {
                adapter.platform == input.account.platform
                    && adapter.account == input.account.account
                    && adapter
                        .allowed_scopes
                        .iter()
                        .any(|scope| scope.observe && scope.reply)
            })
        {
            return Err(IngressError::Invalid);
        }
        let (work, jobs) = mpsc::sync_channel::<ReplyWork>(1);
        let (completion, receipts) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("aelia-platform-reply".into())
            .spawn(move || {
                while let Ok(job) = jobs.recv() {
                    let receipt = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        sender.send(&job.claim, job.text)
                    }))
                    .unwrap_or(PlatformReceipt::Uncertain);
                    let receipt = match receipt {
                        PlatformReceipt::Acknowledged { ref external_id }
                            if !valid_perception_id(external_id) =>
                        {
                            PlatformReceipt::Uncertain
                        }
                        receipt => receipt,
                    };
                    if completion.send((job.claim, receipt)).is_err() {
                        break;
                    }
                }
            })
            .map_err(|_| IngressError::Unavailable)?;
        self.replies.push((
            input.account.clone(),
            ReplyLane {
                work,
                receipts,
                _worker: worker,
                busy: false,
                pending_receipt: None,
            },
        ));
        Ok(())
    }

    pub fn collect_receipts(&mut self, now_ms: u64) {
        for (_, lane) in &mut self.replies {
            let receipt = lane
                .pending_receipt
                .take()
                .or_else(|| lane.receipts.try_recv().ok());
            if let Some((claim, receipt)) = receipt {
                match self
                    .controller
                    .settle_delivery(&claim, receipt.clone(), now_ms)
                {
                    Ok(()) => lane.busy = false,
                    Err(_) => {
                        lane.pending_receipt = Some((claim, receipt));
                        if !self.controller.admits_observation() {
                            self.admission_open.store(false, Ordering::Release);
                        }
                    }
                }
            }
        }
    }

    pub fn has_inflight_replies(&self) -> bool {
        self.replies.iter().any(|(_, lane)| lane.busy)
    }

    pub fn reply_failures(&self) -> u64 {
        self.reply_failures
    }
    pub(super) fn submit_last_reply(&mut self, now_ms: u64) {
        let Some(decision) = self
            .controller
            .last_decision()
            .filter(|decision| decision.reason == DecisionReason::LocalGreeting)
        else {
            return;
        };
        if self.replies.is_empty() {
            return;
        }
        if self.collecting_replies {
            if self.pending_replies.len() >= 32 {
                self.reply_failures += 1;
            } else {
                self.pending_replies
                    .push_back((decision.decision_id.clone(), now_ms));
            }
            return;
        }
        let id = decision.decision_id.clone();
        self.submit_reply_by_id(&id, now_ms);
    }

    pub(super) fn submit_reply_by_id(&mut self, id: &str, now_ms: u64) {
        let record = match self.controller.store().participation(id) {
            Ok(Some(record)) if record.message.is_some() => record,
            Ok(_) => return,
            Err(_) => {
                self.reply_failures += 1;
                return;
            }
        };
        self.submit_reply(record, now_ms);
    }

    fn submit_reply(&mut self, record: ParticipationRecord, now_ms: u64) {
        let Some(message) = &record.message else {
            return;
        };
        let account = SourceAccount::from(&message.scope);
        let Some((_, lane)) = self.replies.iter_mut().find(|(key, _)| key == &account) else {
            return;
        };
        if lane.busy {
            self.reply_failures += 1;
            return;
        }
        let (claim, text) = match self.controller.claim_greeting(&record, now_ms) {
            Ok(work) => work,
            Err(DeliveryError::NotPending) => return,
            Err(_) => {
                self.reply_failures += 1;
                return;
            }
        };
        match lane.work.try_send(ReplyWork { claim, text }) {
            Ok(()) => lane.busy = true,
            Err(TrySendError::Full(job) | TrySendError::Disconnected(job)) => {
                self.reply_failures += 1;
                lane.pending_receipt = Some((job.claim, PlatformReceipt::DefinitiveFailure));
                lane.busy = true;
            }
        }
    }

    pub fn dispatch_next(
        &mut self,
        now_ms: u64,
    ) -> Option<(SourceAccount, Result<IngressReceipt, IngressError>)> {
        self.collect_receipts(now_ms);
        if !self.controller.admits_observation() {
            return None;
        }
        for _ in 0..self.lanes.len() {
            let (account, receiver) = &self.lanes[self.next_lane];
            self.next_lane = (self.next_lane + 1) % self.lanes.len();
            if account.platform == Platform::TelegramBot {
                continue;
            }
            if let Ok(message) = receiver.try_recv() {
                let account = account.clone();
                let started = Instant::now();
                let receipt = self.controller.ingest_at(message.event, now_ms);
                self.measure(account.platform, message.enqueued_at, started, receipt);
                if receipt == Ok(IngressReceipt::AcceptedTransient)
                    && self.admission_open.load(Ordering::Acquire)
                {
                    self.submit_last_reply(now_ms);
                }
                if !self.controller.admits_observation() {
                    self.admission_open.store(false, Ordering::Release);
                }
                return Some((account, receipt));
            }
        }
        None
    }
    pub fn revoke_reply(&mut self, scope: &ConversationScope) -> Result<usize, DeliveryError> {
        let result = self.controller.revoke_reply(scope);
        if !self.controller.admits_observation() {
            self.admission_open.store(false, Ordering::Release);
        }
        result
    }
}
