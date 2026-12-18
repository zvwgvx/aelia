use super::gateway::{GatewayAction, GatewayError, GatewayState};
use serde_json::Value;

#[derive(PartialEq, Eq)]
pub enum ProtocolAction {
    Identify,
    Resume {
        session_id: String,
        sequence: u64,
    },
    Ready,
    Dispatch {
        name: String,
        sequence: u64,
        data: Value,
    },
    Heartbeat(Option<u64>),
    Reconnect,
    None,
}

impl std::fmt::Debug for ProtocolAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Identify => f.write_str("Identify"),
            Self::Resume { .. } => f.write_str("Resume([REDACTED])"),
            Self::Ready => f.write_str("Ready"),
            Self::Dispatch { name, sequence, .. } => f
                .debug_struct("Dispatch")
                .field("name", name)
                .field("sequence", sequence)
                .field("data", &"[REDACTED]")
                .finish(),
            Self::Heartbeat(sequence) => f.debug_tuple("Heartbeat").field(sequence).finish(),
            Self::Reconnect => f.write_str("Reconnect"),
            Self::None => f.write_str("None"),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ProtocolError {
    InvalidFrame,
    PendingDispatch,
    NoPendingDispatch,
    Gateway(GatewayError),
}

pub struct DiscordProtocol {
    state: GatewayState,
    pending: Option<u64>,
    active: bool,
    resuming: bool,
    identifying: bool,
}

impl Default for DiscordProtocol {
    fn default() -> Self {
        Self::new()
    }
}

impl DiscordProtocol {
    pub fn new() -> Self {
        Self {
            state: GatewayState::new(),
            pending: None,
            active: false,
            resuming: false,
            identifying: false,
        }
    }

    pub fn receive(&mut self, frame: &Value, now: u64) -> Result<ProtocolAction, ProtocolError> {
        let op = frame
            .get("op")
            .and_then(Value::as_u64)
            .ok_or(ProtocolError::InvalidFrame)?;
        let data = frame.get("d").ok_or(ProtocolError::InvalidFrame)?;
        if crate::platform::queue::value_weight(data, 0).is_none_or(|size| size > 2 * 1024 * 1024) {
            return Err(ProtocolError::InvalidFrame);
        }
        match op {
            10 => {
                let interval = data
                    .get("heartbeat_interval")
                    .and_then(Value::as_u64)
                    .ok_or(ProtocolError::InvalidFrame)?;
                let action = self
                    .state
                    .hello(interval, now)
                    .map_err(ProtocolError::Gateway)?;
                self.active = false;
                self.resuming = matches!(action, GatewayAction::Resume { .. });
                self.identifying = matches!(action, GatewayAction::Identify);
                Ok(match action {
                    GatewayAction::Identify => ProtocolAction::Identify,
                    GatewayAction::Resume {
                        session_id,
                        sequence,
                    } => ProtocolAction::Resume {
                        session_id,
                        sequence,
                    },
                    _ => return Err(ProtocolError::InvalidFrame),
                })
            }
            0 => {
                if self.pending.is_some() {
                    return Err(ProtocolError::PendingDispatch);
                }
                let sequence = frame
                    .get("s")
                    .and_then(Value::as_u64)
                    .ok_or(ProtocolError::InvalidFrame)?;
                let name = frame
                    .get("t")
                    .and_then(Value::as_str)
                    .ok_or(ProtocolError::InvalidFrame)?;
                if name == "READY" {
                    if !self.identifying {
                        return Err(ProtocolError::InvalidFrame);
                    }
                    let session = data
                        .get("session_id")
                        .and_then(Value::as_str)
                        .ok_or(ProtocolError::InvalidFrame)?;
                    self.state
                        .ready(session.to_owned(), sequence)
                        .map_err(ProtocolError::Gateway)?;
                    self.active = true;
                    self.resuming = false;
                    self.identifying = false;
                    Ok(ProtocolAction::Ready)
                } else {
                    if !self.active {
                        if name != "RESUMED" || !self.resuming {
                            return Err(ProtocolError::InvalidFrame);
                        }
                        self.active = true;
                        self.resuming = false;
                    }
                    self.pending = Some(sequence);
                    Ok(ProtocolAction::Dispatch {
                        name: name.to_owned(),
                        sequence,
                        data: data.clone(),
                    })
                }
            }
            1 => match self
                .state
                .heartbeat_requested()
                .map_err(ProtocolError::Gateway)?
            {
                GatewayAction::Heartbeat(sequence) => Ok(ProtocolAction::Heartbeat(sequence)),
                _ => Err(ProtocolError::InvalidFrame),
            },
            11 => {
                self.state.heartbeat_ack().map_err(ProtocolError::Gateway)?;
                Ok(ProtocolAction::None)
            }
            7 => {
                self.disconnected();
                Ok(ProtocolAction::Reconnect)
            }
            9 => {
                match data.as_bool().ok_or(ProtocolError::InvalidFrame)? {
                    true => self.disconnected(),
                    false => {
                        self.state.invalid_session();
                        self.pending = None;
                        self.active = false;
                        self.resuming = false;
                        self.identifying = false;
                    }
                }
                Ok(ProtocolAction::Reconnect)
            }
            _ => Ok(ProtocolAction::None),
        }
    }

    pub fn accept_dispatch(&mut self) -> Result<(), ProtocolError> {
        let sequence = self.pending.ok_or(ProtocolError::NoPendingDispatch)?;
        self.state
            .dispatch(sequence)
            .map_err(ProtocolError::Gateway)?;
        self.pending = None;
        Ok(())
    }

    pub fn heartbeat_due(&mut self, now: u64) -> Result<Option<ProtocolAction>, ProtocolError> {
        Ok(self
            .state
            .heartbeat_due(now)
            .map_err(ProtocolError::Gateway)?
            .map(|action| match action {
                GatewayAction::Heartbeat(sequence) => ProtocolAction::Heartbeat(sequence),
                GatewayAction::Reconnect => ProtocolAction::Reconnect,
                _ => unreachable!(),
            }))
    }

    pub fn disconnected(&mut self) {
        self.state.disconnected();
        self.pending = None;
        self.active = false;
        self.resuming = false;
        self.identifying = false;
    }
}
