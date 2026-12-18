use super::*;

#[derive(Clone)]
pub struct PlatformIngress {
    pub(super) account: SourceAccount,
    pub(super) policy: Arc<PerceptionConfig>,
    pub(super) sender: AdmissionSender<AdmittedMessage>,
    pub(super) open: Arc<AtomicBool>,
}

impl PlatformIngress {
    pub fn account(&self) -> &SourceAccount {
        &self.account
    }

    pub fn queue(&self, event: MessageEvent) -> Result<(), IngressError> {
        if !self.open.load(Ordering::Acquire) {
            return Err(IngressError::Retryable);
        }
        if self.account != (&event.scope).into() || self.account.platform == Platform::TelegramBot {
            return Err(IngressError::Invalid);
        }
        self.sender
            .try_send(AdmittedMessage {
                permission: aelia_core::perception::IngressDecision::ObserveOnly,
                event,
                correlation: None,
                enqueued_at: Instant::now(),
            })
            .map_err(|error| match error {
                EnqueueError::Full(_) => IngressError::Retryable,
                EnqueueError::Disconnected(_) => IngressError::Unavailable,
            })
    }
}
