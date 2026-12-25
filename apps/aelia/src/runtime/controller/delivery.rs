use super::*;

impl<E: EnginePort> Controller<E> {
    pub(crate) fn close_local_presentations(&mut self, now: u64) -> Result<(), ControllerError> {
        let result = self
            .store
            .recover_local_presentations(now)
            .map_err(ControllerError::from);
        self.note_failure(&result);
        result
    }
    pub fn take_tick_turn(&mut self) -> Option<IngestOutcome> {
        self.last_tick_turn.take().map(|(outcome, _)| outcome)
    }

    pub(crate) fn take_presentable_tick_turn(&mut self) -> Option<(LocalTerminal, IngestOutcome)> {
        let (outcome, terminal) = self.last_tick_turn.take()?;
        self.pending_engine
            .is_none()
            .then_some((terminal?, outcome))
    }

    pub(crate) fn pending_terminal(&self) -> Option<LocalTerminal> {
        self.pending_local_reply
            .and_then(|(_, _, terminal)| terminal)
    }

    pub(crate) fn disconnect_terminal(&mut self, terminal: LocalTerminal) {
        self.deferred
            .retain(|entry| entry.terminal != Some(terminal));
        self.working.retain(|entry| entry.session != terminal.0);
        if self
            .pending_attention
            .as_ref()
            .is_some_and(|(_, owner, _)| *owner == terminal)
        {
            self.pending_attention = None;
        }
    }

    pub(super) fn prepare_local_presentation(
        &mut self,
        draft: LocalPresentationDraft<'_>,
        now: u64,
    ) -> Result<LocalPresentationIntent, ControllerError> {
        let result = ActionGateway::new(&mut self.store, &self.config.perception)
            .prepare_local(draft, now)
            .map_err(ControllerError::from);
        self.note_failure(&result);
        result
    }

    pub(crate) fn claim_local_presentation(
        &mut self,
        id: DeliveryId,
        terminal: LocalTerminal,
        text: String,
        now: u64,
    ) -> Result<LocalDispatchClaim, ControllerError> {
        self.require_ready()?;
        let attention = self
            .pending_attention
            .as_ref()
            .filter(|(delivery, owner, _)| *delivery == id && *owner == terminal)
            .map(|(_, _, proposal)| proposal);
        let result = ActionGateway::new(&mut self.store, &self.config.perception)
            .claim_local_with_attention(
                id,
                terminal,
                text,
                now,
                attention.map(|p| (p, &self.config.cognition)),
            )
            .map_err(ControllerError::from);
        if attention.is_some() && result.is_ok() {
            self.pending_attention = None;
        }
        self.note_failure(&result);
        result
    }

    pub(crate) fn abandon_local_presentation(
        &mut self,
        id: DeliveryId,
        terminal: LocalTerminal,
        now: u64,
    ) -> Result<(), ControllerError> {
        if self
            .pending_attention
            .as_ref()
            .is_some_and(|(delivery, owner, _)| *delivery == id && *owner == terminal)
        {
            self.pending_attention = None;
        }
        let result = ActionGateway::new(&mut self.store, &self.config.perception)
            .abandon_local(id, terminal, now)
            .map_err(ControllerError::from);
        self.note_failure(&result);
        result
    }

    pub(crate) fn record_local_render(
        &mut self,
        completion: LocalRenderCompletion,
        chat_session: Option<u64>,
        now: u64,
    ) -> Result<Option<LocalPresentationReceipt>, ControllerError> {
        let decision_id = completion.intent().decision_id.clone();
        let working = chat_session
            .filter(|session| *session == completion.intent().target.terminal.0)
            .zip(completion.text())
            .filter(|(_, text)| text.len() <= MAX_WORKING_BYTES)
            .map(|(session, text)| (session, completion.intent().target.clone(), text.to_owned()));
        let result = ActionGateway::new(&mut self.store, &self.config.perception)
            .record_local_render(completion, now)
            .map_err(ControllerError::from);
        self.note_failure(&result);
        if let (Ok(Some(receipt)), Some((session, target, text))) = (&result, working)
            && let Ok(scope) = self.store.local_chat_scope_for(&decision_id)
        {
            self.remember_working_reply(
                session,
                now,
                receipt.sequence,
                (&target.recipient, &target.audience, scope),
                &text,
            );
        }
        result
    }
    pub fn revoke_reply(&mut self, scope: &ConversationScope) -> Result<usize, DeliveryError> {
        let result = self
            .store
            .revoke_reply(scope, self.config.perception.revision());
        if matches!(result, Err(DeliveryError::Store(CommitError::Unavailable))) {
            self.lifecycle.update_health(Availability::default());
        }
        result
    }

    pub(crate) fn claim_greeting(
        &mut self,
        record: &ParticipationRecord,
        now: u64,
    ) -> Result<(DispatchClaim, &'static str), DeliveryError> {
        self.require_ready().map_err(|_| DeliveryError::Denied)?;
        let message = record.message.as_ref().ok_or(DeliveryError::Denied)?;
        let target = target_for(&record.decision, message)?;
        let mut gateway = ActionGateway::new(&mut self.store, &self.config.perception);
        let intent = gateway.prepare(&record.decision.decision_id, &target, now)?;
        match gateway.claim(intent.delivery_id, now) {
            Ok(claim) => Ok((claim, "Hello.")),
            Err(error) => {
                if !matches!(error, DeliveryError::NotPending)
                    && let Err(DeliveryError::Store(CommitError::Unavailable)) =
                        gateway.abandon_pending(intent.delivery_id)
                {
                    self.lifecycle.update_health(Availability::default());
                }
                if matches!(error, DeliveryError::Store(CommitError::Unavailable)) {
                    self.lifecycle.update_health(Availability::default());
                }
                Err(error)
            }
        }
    }

    pub(crate) fn settle_delivery(
        &mut self,
        claim: &DispatchClaim,
        receipt: PlatformReceipt,
        now: u64,
    ) -> Result<(), DeliveryError> {
        let result = ActionGateway::new(&mut self.store, &self.config.perception)
            .record_receipt(claim, receipt, now);
        if matches!(result, Err(DeliveryError::Store(CommitError::Unavailable))) {
            self.lifecycle.update_health(Availability::default());
        }
        result
    }
}
