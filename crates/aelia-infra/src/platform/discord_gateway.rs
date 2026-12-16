#[derive(PartialEq, Eq)]
pub enum GatewayAction {
    Identify,
    Resume { session_id: String, sequence: u64 },
    Heartbeat(Option<u64>),
    Reconnect,
}

impl std::fmt::Debug for GatewayAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Identify => f.write_str("Identify"),
            Self::Resume { sequence, .. } => f
                .debug_struct("Resume")
                .field("session_id", &"[REDACTED]")
                .field("sequence", sequence)
                .finish(),
            Self::Heartbeat(sequence) => f.debug_tuple("Heartbeat").field(sequence).finish(),
            Self::Reconnect => f.write_str("Reconnect"),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum GatewayError {
    InvalidInterval,
    NotConnected,
    InvalidSession,
    SequenceRegression,
    UnexpectedAck,
}

#[derive(Default)]
pub struct GatewayState {
    session_id: Option<String>,
    sequence: Option<u64>,
    interval: Option<u64>,
    next_heartbeat: u64,
    awaiting_ack: bool,
}

impl GatewayState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn hello(&mut self, interval: u64, now: u64) -> Result<GatewayAction, GatewayError> {
        if interval == 0 {
            return Err(GatewayError::InvalidInterval);
        }
        self.interval = Some(interval);
        self.next_heartbeat = now.saturating_add(interval);
        self.awaiting_ack = false;
        Ok(match (&self.session_id, self.sequence) {
            (Some(session_id), Some(sequence)) => GatewayAction::Resume {
                session_id: session_id.clone(),
                sequence,
            },
            _ => GatewayAction::Identify,
        })
    }

    pub fn ready(&mut self, session_id: String, sequence: u64) -> Result<(), GatewayError> {
        if self.interval.is_none() {
            return Err(GatewayError::NotConnected);
        }
        if session_id.is_empty() {
            return Err(GatewayError::InvalidSession);
        }
        self.session_id = Some(session_id);
        self.sequence = Some(sequence);
        Ok(())
    }

    pub fn dispatch(&mut self, sequence: u64) -> Result<(), GatewayError> {
        if self.interval.is_none() {
            return Err(GatewayError::NotConnected);
        }
        if self.sequence.is_some_and(|previous| sequence < previous) {
            return Err(GatewayError::SequenceRegression);
        }
        self.sequence = Some(sequence);
        Ok(())
    }

    pub fn heartbeat_due(&mut self, now: u64) -> Result<Option<GatewayAction>, GatewayError> {
        let interval = self.interval.ok_or(GatewayError::NotConnected)?;
        if now < self.next_heartbeat {
            return Ok(None);
        }
        if self.awaiting_ack {
            self.disconnected();
            return Ok(Some(GatewayAction::Reconnect));
        }
        self.awaiting_ack = true;
        self.next_heartbeat = now.saturating_add(interval);
        Ok(Some(GatewayAction::Heartbeat(self.sequence)))
    }

    pub fn heartbeat_requested(&mut self) -> Result<GatewayAction, GatewayError> {
        if self.interval.is_none() {
            return Err(GatewayError::NotConnected);
        }
        self.awaiting_ack = true;
        Ok(GatewayAction::Heartbeat(self.sequence))
    }

    pub fn heartbeat_ack(&mut self) -> Result<(), GatewayError> {
        if !self.awaiting_ack {
            return Err(GatewayError::UnexpectedAck);
        }
        self.awaiting_ack = false;
        Ok(())
    }

    pub fn disconnected(&mut self) {
        self.interval = None;
        self.awaiting_ack = false;
    }

    pub fn invalid_session(&mut self) {
        self.disconnected();
        self.session_id = None;
        self.sequence = None;
    }
}
