use super::*;

impl<E: EnginePort> Controller<E> {
    /// Ingest one transient text observation.
    pub fn ingest_text(
        &mut self,
        speaker: &str,
        addressed_entity: Option<&str>,
        text: &str,
        now: u64,
        evidence_ref: &str,
    ) -> Result<IngestOutcome, ControllerError> {
        let started = std::time::Instant::now();
        self.ingest_local_text(
            Some(speaker),
            addressed_entity,
            text,
            evidence_ref,
            None,
            || now.saturating_add(u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)),
        )
    }

    pub fn ingest_local_text(
        &mut self,
        speaker: Option<&str>,
        addressed_entity: Option<&str>,
        text: &str,
        request_id: &str,
        deadline: Option<u64>,
        clock: impl FnMut() -> u64,
    ) -> Result<IngestOutcome, ControllerError> {
        self.ingest_local_turn(
            speaker,
            addressed_entity,
            text,
            request_id,
            LocalTurnOptions {
                deadline,
                ..LocalTurnOptions::default()
            },
            clock,
        )
    }

    pub(super) fn ingest_local_turn(
        &mut self,
        speaker: Option<&str>,
        addressed_entity: Option<&str>,
        text: &str,
        request_id: &str,
        options: LocalTurnOptions<'_>,
        clock: impl FnMut() -> u64,
    ) -> Result<IngestOutcome, ControllerError> {
        let LocalTurnOptions {
            deadline,
            memory_query,
            chat_session,
            terminal,
            decision,
            disclosure,
        } = options;
        self.require_ready()?;
        if speaker.is_some_and(|value| !valid_perception_id(value))
            || addressed_entity.is_some_and(|value| !valid_perception_id(value))
            || !valid_perception_id(request_id)
            || disclosure.is_some_and(|meta| !meta.topology.is_valid())
            || text.trim().is_empty()
            || text.len() > MAX_MESSAGE_BYTES
        {
            return Err(ControllerError::InvalidInput);
        }
        let source_key = format!(
            "{}:{request_id}",
            if memory_query.is_some() {
                "local-memory"
            } else {
                "local"
            }
        );
        if !valid_perception_id(&source_key) {
            return Err(ControllerError::InvalidInput);
        }
        let turn = Turn {
            social: SocialContext {
                speaker: speaker.map(ActorId::new),
                addressed_entity: addressed_entity.map(EntityId::new),
                audience: local_social_audience(disclosure, speaker),
                message: None,
            },
            text: Some(text),
            origin: Origin::External,
            authority: InputAuthority::Local,
            evidence: request_id,
            source_key: Some(&source_key),
            deadline,
            closes_defer: None,
            checkpoint: None,
            memory_query,
            chat_session,
            terminal,
            decision,
            disclosure,
            deferred_text_expiry: None,
        };
        let result = self.evaluate_turn(turn, clock);
        self.note_failure(&result);
        result
    }

    pub fn ingest(&mut self, event: MessageEvent) -> Result<IngressReceipt, IngressError> {
        let now = event.observed_at;
        self.ingest_at(event, now)
    }

    pub fn ingest_at(
        &mut self,
        event: MessageEvent,
        now_ms: u64,
    ) -> Result<IngressReceipt, IngressError> {
        self.ingest_message(event, now_ms, None)
    }

    pub(crate) fn begin_ingress_prefix(&mut self) -> Result<IngressPrefixSnapshot, IngressError> {
        self.require_ready()?;
        let result = self
            .store
            .check_storage_admission()
            .map_err(ControllerError::from);
        self.note_failure(&result);
        result?;
        self.store
            .begin_ingress_prefix()
            .map_err(IngressError::from)?;
        Ok(IngressPrefixSnapshot {
            deferred: self.deferred.clone(),
            decision: self.last_decision.clone(),
        })
    }

    pub(crate) fn finish_ingress_prefix(
        &mut self,
        snapshot: IngressPrefixSnapshot,
        commit: bool,
    ) -> Result<(), IngressError> {
        let result = self.store.finish_ingress_prefix(commit);
        if !commit || result.is_err() {
            if commit {
                let _ = self.store.finish_ingress_prefix(false);
            }
            self.deferred = snapshot.deferred;
            self.last_decision = snapshot.decision;
        }
        let result = result.map_err(ControllerError::from);
        self.note_failure(&result);
        result.map_err(IngressError::from)
    }

    pub fn ingest_checkpointed(
        &mut self,
        event: MessageEvent,
        now_ms: u64,
        checkpoint: &CheckpointTransition,
    ) -> Result<IngressReceipt, IngressError> {
        self.ingest_message(event, now_ms, Some(checkpoint))
    }

    fn ingest_message(
        &mut self,
        event: MessageEvent,
        now_ms: u64,
        checkpoint: Option<&CheckpointTransition>,
    ) -> Result<IngressReceipt, IngressError> {
        self.require_ready()?;
        if !event.scope.is_valid() || event.scope.platform == Platform::LocalChat {
            return Err(IngressError::Invalid);
        }
        if let Some(checkpoint) = checkpoint {
            let update_id = checkpoint
                .next
                .cursor
                .checked_sub(1)
                .filter(|id| *id > 0)
                .ok_or(IngressError::Invalid)?;
            let source_id = format!("telegram:{}:{update_id}", checkpoint.next.epoch);
            if checkpoint.next.account != (&event.scope).into()
                || checkpoint.next.policy_revision != self.config.perception.revision()
                || event.source_identity.stable_id() != Some(&source_id)
            {
                return Err(IngressError::Invalid);
            }
        } else if event.scope.platform == Platform::TelegramBot
            && event.source_identity.stable_id().is_some()
        {
            return Err(IngressError::Invalid);
        }
        let mut permission = PerceptionPolicy::new(&self.config.perception).authorize(&event.scope);
        if permission == IngressDecision::ObserveAndReply {
            let revoked = self
                .store
                .reply_revoked(&event.scope, self.config.perception.revision())
                .map_err(ControllerError::from);
            self.note_failure(&revoked);
            if revoked?
                || self
                    .store
                    .reply_grant(&event.scope)
                    .map_err(IngressError::from)?
                    .is_some_and(|grant| {
                        !grant.allows(&event.scope, self.config.perception.revision(), now_ms)
                    })
            {
                permission = IngressDecision::ObserveOnly;
            }
        }
        if permission == IngressDecision::Denied {
            return self.checkpoint_terminal(checkpoint, IngressReceipt::IgnoredByPolicy);
        }
        if event.origin == Origin::OwnOutput {
            return self.checkpoint_terminal(checkpoint, IngressReceipt::IgnoredByPolicy);
        }
        if !valid_perception_id(&event.message_id)
            || event
                .source_identity
                .stable_id()
                .is_some_and(|id| !valid_perception_id(id))
            || event
                .actor
                .as_ref()
                .is_some_and(|actor| !valid_perception_id(actor.as_str()))
            || event
                .addressed_entity
                .as_ref()
                .is_some_and(|id| !valid_perception_id(id.as_str()))
            || matches!(&event.reply_to, ReplyReference::Message(id) if !valid_perception_id(id))
            || matches!(&event.mentions, Some(ids) if ids.len() > MAX_MENTIONS || ids.iter().any(|id| !valid_perception_id(id.as_str())))
            || matches!(&event.content, MessageContent::Present(text) if text.len() > MAX_MESSAGE_BYTES)
            || matches!(event.operation, MessageOperation::Delete)
                != matches!(&event.content, MessageContent::NoneForDelete)
            || event.origin != Origin::External
        {
            return Err(IngressError::Invalid);
        }
        if let Some(checkpoint) = checkpoint
            && self
                .store
                .source_checkpoint(&checkpoint.next.account)
                .map_err(IngressError::from)?
                .as_ref()
                == Some(&checkpoint.next)
        {
            return Ok(IngressReceipt::Duplicate);
        }
        let source_key = message_source_key(&event);
        if let Some(key) = &source_key
            && self
                .store
                .participation_for_source(key)
                .map_err(IngressError::from)?
                .is_some()
        {
            return self.checkpoint_terminal(checkpoint, IngressReceipt::Duplicate);
        }
        let social = social_context(&self.config.entity, &event)?;
        let text = match (&event.content, event.operation) {
            (MessageContent::Present(text), MessageOperation::Create) if !text.is_empty() => {
                Some(text.as_str())
            }
            _ => None,
        };
        let turn = Turn {
            social,
            text,
            origin: event.origin,
            authority: InputAuthority::Platform(permission),
            evidence: source_key.as_deref().unwrap_or("message:uncorrelated"),
            source_key: source_key.as_deref(),
            deadline: None,
            closes_defer: None,
            checkpoint,
            memory_query: None,
            chat_session: None,
            terminal: None,
            decision: None,
            disclosure: None,
            deferred_text_expiry: None,
        };
        let result = self.evaluate_turn(turn, || now_ms);
        self.note_failure(&result);
        result
            .map(|_| IngressReceipt::AcceptedTransient)
            .map_err(Into::into)
    }

    pub fn checkpoint_terminal(
        &mut self,
        checkpoint: Option<&CheckpointTransition>,
        receipt: IngressReceipt,
    ) -> Result<IngressReceipt, IngressError> {
        self.require_ready()?;
        if !matches!(
            receipt,
            IngressReceipt::IgnoredByPolicy | IngressReceipt::Duplicate
        ) {
            return Err(IngressError::Invalid);
        }
        if let Some(checkpoint) = checkpoint {
            if checkpoint.next.policy_revision != self.config.perception.revision() {
                return Err(IngressError::Invalid);
            }
            let result = self
                .store
                .commit_source_checkpoint(checkpoint, receipt)
                .map_err(ControllerError::from);
            self.note_failure(&result);
            result?;
        }
        Ok(receipt)
    }
}

impl<E: EnginePort> IngressPort for Controller<E> {
    fn submit(&mut self, event: MessageEvent) -> Result<IngressReceipt, IngressError> {
        self.ingest(event)
    }
}

fn social_context(entity: &EntityId, event: &MessageEvent) -> Result<SocialContext, IngressError> {
    let speaker = event
        .actor
        .as_ref()
        .filter(|_| event.attribution_confident)
        .cloned();
    let audience = match &event.audience {
        PerceptionAudience::Direct { participant }
            if event.scope.kind == aelia_domain::ConversationKind::Direct =>
        {
            if participant
                .as_ref()
                .is_some_and(|actor| !valid_perception_id(actor.as_str()))
            {
                return Err(IngressError::Invalid);
            }
            participant
                .as_ref()
                .or(speaker.as_ref())
                .map_or(Audience::Unknown, |actor| {
                    Audience::Participant(actor.clone())
                })
        }
        PerceptionAudience::Group if event.scope.kind == aelia_domain::ConversationKind::Group => {
            Audience::Group
        }
        PerceptionAudience::Unknown => Audience::Unknown,
        _ => return Err(IngressError::Invalid),
    };
    let addressed_entity = if speaker.is_some()
        && (event.addressed_entity.as_ref() == Some(entity)
            || event.mentions_own_account == Some(true)
            || matches!(audience, Audience::Participant(_)))
    {
        Some(entity.clone())
    } else {
        None
    };
    Ok(SocialContext {
        speaker: speaker.clone(),
        audience,
        addressed_entity: addressed_entity.clone(),
        message: Some(MessageMetadata {
            scope: event.scope.clone(),
            operation: event.operation,
            message_id: event.message_id.clone(),
            speaker,
            addressed_entity,
            mentions: event.mentions.clone(),
            reply_to: event.reply_to.clone(),
            observed_at: event.observed_at,
            occurred_at: event.occurred_at,
            attribution_confident: event.attribution_confident,
        }),
    })
}
