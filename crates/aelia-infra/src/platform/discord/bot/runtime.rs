use super::protocol::{DiscordProtocol, ProtocolAction, ProtocolError};
use super::transport::{DiscordTransport, DiscordTransportError};
use serde_json::{Value, json};

#[derive(Debug, PartialEq, Eq)]
pub enum DispatchAdmission {
    Ignored,
    Queued,
    AwaitingCompletion,
    Retry,
    Disconnected,
}

pub struct PendingDiscordDispatch {
    name: String,
    data: Value,
    queued: bool,
}

impl PendingDiscordDispatch {
    pub fn new(name: String, data: Value) -> Self {
        Self {
            name,
            data,
            queued: false,
        }
    }

    pub fn admit(
        &mut self,
        policy: &aelia_core::perception::PerceptionPolicy<'_>,
        normalizer: &super::super::normalization::DiscordNormalizer,
        channel: super::super::normalization::DiscordChannel,
        observed_at: u64,
        sender: &crate::platform::queue::AdmissionSender<crate::platform::ingress::AdmittedMessage>,
    ) -> Result<DispatchAdmission, crate::platform::ingress::IngressError> {
        if self.queued {
            return Ok(DispatchAdmission::AwaitingCompletion);
        }
        let result = crate::platform::ingress::enqueue_discord_dispatch(
            policy,
            normalizer,
            &self.name,
            &self.data,
            channel,
            observed_at,
            sender,
        )?;
        Ok(match result {
            crate::platform::ingress::DiscordAdmission::Ignored => DispatchAdmission::Ignored,
            crate::platform::ingress::DiscordAdmission::Queued => {
                self.queued = true;
                DispatchAdmission::Queued
            }
            crate::platform::ingress::DiscordAdmission::Retry => DispatchAdmission::Retry,
            crate::platform::ingress::DiscordAdmission::Disconnected => {
                DispatchAdmission::Disconnected
            }
        })
    }
}

#[derive(PartialEq, Eq)]
pub enum RuntimeAction {
    Progress,
    Dispatch { name: String, data: Value },
    Reconnect,
}

impl std::fmt::Debug for RuntimeAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Progress => f.write_str("Progress"),
            Self::Dispatch { name, .. } => f
                .debug_struct("Dispatch")
                .field("name", name)
                .field("data", &"[REDACTED]")
                .finish(),
            Self::Reconnect => f.write_str("Reconnect"),
        }
    }
}

#[derive(Debug)]
pub enum RuntimeError {
    InvalidCredential,
    Transport(DiscordTransportError),
    Protocol(ProtocolError),
}

pub struct DiscordRuntime {
    transport: DiscordTransport,
    protocol: DiscordProtocol,
    token: String,
    intents: u64,
}

impl DiscordRuntime {
    pub fn new(
        mut transport: DiscordTransport,
        token: &str,
        intents: u64,
    ) -> Result<Self, RuntimeError> {
        if token.is_empty()
            || token.len() > 512
            || token
                .bytes()
                .any(|b| b.is_ascii_whitespace() || !b.is_ascii_graphic())
        {
            return Err(RuntimeError::InvalidCredential);
        }
        transport
            .set_read_timeout(std::time::Duration::from_millis(250))
            .map_err(RuntimeError::Transport)?;
        Ok(Self {
            transport,
            protocol: DiscordProtocol::new(),
            token: token.to_owned(),
            intents,
        })
    }

    pub fn step(&mut self, now_ms: u64) -> Result<RuntimeAction, RuntimeError> {
        if let Some(action) = self
            .protocol
            .heartbeat_due(now_ms)
            .or_else(|error| match error {
                ProtocolError::Gateway(super::gateway::GatewayError::NotConnected) => Ok(None),
                _ => Err(error),
            })
            .map_err(RuntimeError::Protocol)?
        {
            return self.handle(action);
        }
        let frame = match self.transport.read_json() {
            Ok(frame) => frame,
            Err(DiscordTransportError::Timeout) => return Ok(RuntimeAction::Progress),
            Err(error) => return Err(RuntimeError::Transport(error)),
        };
        let action = self
            .protocol
            .receive(&frame, now_ms)
            .map_err(RuntimeError::Protocol)?;
        self.handle(action)
    }

    fn handle(&mut self, action: ProtocolAction) -> Result<RuntimeAction, RuntimeError> {
        let frame = match action {
            ProtocolAction::Identify => Some(
                json!({"op":2,"d":{"token":self.token,"intents":self.intents,"properties":{"os":std::env::consts::OS,"browser":"aelia","device":"aelia"}}}),
            ),
            ProtocolAction::Resume {
                session_id,
                sequence,
            } => Some(
                json!({"op":6,"d":{"token":self.token,"session_id":session_id,"seq":sequence}}),
            ),
            ProtocolAction::Heartbeat(sequence) => Some(json!({"op":1,"d":sequence})),
            ProtocolAction::Dispatch { name, data, .. } => {
                return Ok(RuntimeAction::Dispatch { name, data });
            }
            ProtocolAction::Reconnect => return Ok(RuntimeAction::Reconnect),
            ProtocolAction::Ready | ProtocolAction::None => None,
        };
        if let Some(frame) = frame {
            self.transport
                .send_json(&frame)
                .map_err(RuntimeError::Transport)?;
        }
        Ok(RuntimeAction::Progress)
    }

    pub fn replace_transport(
        &mut self,
        mut transport: DiscordTransport,
    ) -> Result<(), RuntimeError> {
        transport
            .set_read_timeout(std::time::Duration::from_millis(250))
            .map_err(RuntimeError::Transport)?;
        self.protocol.disconnected();
        self.transport = transport;
        Ok(())
    }

    pub fn poll_while_pending(&mut self, now_ms: u64) -> Result<RuntimeAction, RuntimeError> {
        if let Some(action) = self
            .protocol
            .heartbeat_due(now_ms)
            .map_err(RuntimeError::Protocol)?
        {
            return self.handle(action);
        }
        let frame = match self.transport.read_json() {
            Ok(frame) => frame,
            Err(DiscordTransportError::Timeout) => return Ok(RuntimeAction::Progress),
            Err(error) => return Err(RuntimeError::Transport(error)),
        };
        if frame.get("op").and_then(Value::as_u64) == Some(0) {
            return Ok(RuntimeAction::Reconnect);
        }
        let action = self
            .protocol
            .receive(&frame, now_ms)
            .map_err(RuntimeError::Protocol)?;
        self.handle(action)
    }

    pub fn accept_dispatch(&mut self) -> Result<(), RuntimeError> {
        self.protocol
            .accept_dispatch()
            .map_err(RuntimeError::Protocol)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;
    use tungstenite::{Message, accept};

    #[test]
    fn reconnect_resumes_from_last_accepted_dispatch() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("ws://{}/", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut ws = accept(stream).unwrap();
            ws.send(Message::Text(
                json!({"op":10,"d":{"heartbeat_interval":1000}})
                    .to_string()
                    .into(),
            ))
            .unwrap();
            ws.read().unwrap();
            ws.send(Message::Text(
                json!({"op":0,"t":"READY","s":1,"d":{"session_id":"fixture"}})
                    .to_string()
                    .into(),
            ))
            .unwrap();
            ws.send(Message::Text(
                json!({"op":0,"t":"MESSAGE_CREATE","s":2,"d":{}})
                    .to_string()
                    .into(),
            ))
            .unwrap();
            ws.send(Message::Text(json!({"op":7,"d":null}).to_string().into()))
                .unwrap();
            let (stream, _) = listener.accept().unwrap();
            let mut ws = accept(stream).unwrap();
            ws.send(Message::Text(
                json!({"op":10,"d":{"heartbeat_interval":1000}})
                    .to_string()
                    .into(),
            ))
            .unwrap();
            let resume: Value =
                serde_json::from_str(&ws.read().unwrap().into_text().unwrap()).unwrap();
            assert_eq!(resume["op"], 6);
            assert_eq!(resume["d"]["seq"], 2);
            assert_eq!(resume["d"]["session_id"], "fixture");
        });
        let transport = DiscordTransport::connect_loopback(&endpoint).unwrap();
        let mut runtime = DiscordRuntime::new(transport, "fixture-token", 0).unwrap();
        assert_eq!(runtime.step(0).unwrap(), RuntimeAction::Progress);
        assert_eq!(runtime.step(1).unwrap(), RuntimeAction::Progress);
        assert!(matches!(
            runtime.step(2).unwrap(),
            RuntimeAction::Dispatch { .. }
        ));
        runtime.accept_dispatch().unwrap();
        assert_eq!(runtime.step(3).unwrap(), RuntimeAction::Reconnect);
        runtime
            .replace_transport(DiscordTransport::connect_loopback(&endpoint).unwrap())
            .unwrap();
        assert_eq!(runtime.step(4).unwrap(), RuntimeAction::Progress);
        server.join().unwrap();
    }

    #[test]
    fn fixture_identifies_and_delivers_dispatch_to_caller() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("ws://{}/", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut ws = accept(stream).unwrap();
            ws.send(Message::Text(
                serde_json::json!({"op":10,"d":{"heartbeat_interval":1000}})
                    .to_string()
                    .into(),
            ))
            .unwrap();
            let identify: Value =
                serde_json::from_str(&ws.read().unwrap().into_text().unwrap()).unwrap();
            assert_eq!(identify["op"], 2);
            assert_eq!(identify["d"]["token"], "fixture-token");
            ws.send(Message::Text(
                serde_json::json!({"op":0,"t":"READY","s":1,"d":{"session_id":"fixture"}})
                    .to_string()
                    .into(),
            ))
            .unwrap();
            ws.send(Message::Text(
                serde_json::json!({"op":0,"t":"MESSAGE_CREATE","s":2,"d":{"id":"42"}})
                    .to_string()
                    .into(),
            ))
            .unwrap();
        });
        let transport = DiscordTransport::connect_loopback(&endpoint).unwrap();
        let mut runtime = DiscordRuntime::new(transport, "fixture-token", 0).unwrap();
        assert_eq!(runtime.step(0).unwrap(), RuntimeAction::Progress);
        assert_eq!(runtime.step(1).unwrap(), RuntimeAction::Progress);
        assert_eq!(
            runtime.step(2).unwrap(),
            RuntimeAction::Dispatch {
                name: "MESSAGE_CREATE".into(),
                data: serde_json::json!({"id":"42"})
            }
        );
        runtime.accept_dispatch().unwrap();
        server.join().unwrap();
    }
}
