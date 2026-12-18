use serde_json::Value;
use std::net::TcpStream;
use tungstenite::{Message, WebSocket, stream::MaybeTlsStream};

#[derive(Debug, PartialEq, Eq)]
pub enum DiscordTransportError {
    InvalidEndpoint,
    Network,
    Timeout,
    InvalidFrame,
}

pub struct DiscordTransport {
    socket: WebSocket<MaybeTlsStream<TcpStream>>,
}

impl DiscordTransport {
    pub fn connect() -> Result<Self, DiscordTransportError> {
        Self::open("wss://gateway.discord.gg/?v=10&encoding=json")
    }

    pub fn connect_loopback(endpoint: &str) -> Result<Self, DiscordTransportError> {
        let url =
            reqwest::Url::parse(endpoint).map_err(|_| DiscordTransportError::InvalidEndpoint)?;
        let loopback = url
            .host_str()
            .and_then(|host| host.parse::<std::net::IpAddr>().ok())
            .is_some_and(|ip| ip.is_loopback());
        if url.scheme() != "ws"
            || !loopback
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
        {
            return Err(DiscordTransportError::InvalidEndpoint);
        }
        Self::open(endpoint)
    }

    fn open(endpoint: &str) -> Result<Self, DiscordTransportError> {
        let config = tungstenite::protocol::WebSocketConfig::default()
            .max_message_size(Some(2 * 1024 * 1024))
            .max_frame_size(Some(2 * 1024 * 1024));
        let (socket, _) = tungstenite::client::connect_with_config(endpoint, Some(config), 0)
            .map_err(|_| DiscordTransportError::Network)?;
        Ok(Self { socket })
    }

    pub fn set_read_timeout(
        &mut self,
        timeout: std::time::Duration,
    ) -> Result<(), DiscordTransportError> {
        let stream = match self.socket.get_mut() {
            MaybeTlsStream::Plain(stream) => stream,
            MaybeTlsStream::Rustls(stream) => &mut stream.sock,
            _ => return Err(DiscordTransportError::Network),
        };
        stream
            .set_read_timeout(Some(timeout))
            .map_err(|_| DiscordTransportError::Network)
    }

    pub fn read_json(&mut self) -> Result<Value, DiscordTransportError> {
        loop {
            match self.socket.read().map_err(|error| match error {
                tungstenite::Error::Io(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    DiscordTransportError::Timeout
                }
                _ => DiscordTransportError::Network,
            })? {
                Message::Text(text) => {
                    return serde_json::from_str(&text)
                        .map_err(|_| DiscordTransportError::InvalidFrame);
                }
                Message::Ping(_) | Message::Pong(_) => continue,
                _ => return Err(DiscordTransportError::InvalidFrame),
            }
        }
    }

    pub fn send_json(&mut self, value: &Value) -> Result<(), DiscordTransportError> {
        self.socket
            .send(Message::Text(value.to_string().into()))
            .map_err(|_| DiscordTransportError::Network)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;
    use tungstenite::{Message, accept};

    #[test]
    fn loopback_transport_exchanges_gateway_frames() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!(
            "ws://{}/?v=10&encoding=json",
            listener.local_addr().unwrap()
        );
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut socket = accept(stream).unwrap();
            socket
                .send(Message::Text(
                    "{\"op\":10,\"d\":{\"heartbeat_interval\":1000}}".into(),
                ))
                .unwrap();
            let text = socket.read().unwrap().into_text().unwrap();
            let value: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(value, serde_json::json!({"op": 1, "d": null}));
        });
        let mut client = DiscordTransport::connect_loopback(&endpoint).unwrap();
        assert_eq!(client.read_json().unwrap()["op"], 10);
        client
            .send_json(&serde_json::json!({"op":1,"d":null}))
            .unwrap();
        server.join().unwrap();
    }

    #[test]
    fn read_timeout_returns_control_to_heartbeat_scheduler() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("ws://{}/", listener.local_addr().unwrap());
        let (release, wait) = std::sync::mpsc::channel();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let _socket = accept(stream).unwrap();
            wait.recv().unwrap();
        });
        let mut client = DiscordTransport::connect_loopback(&endpoint).unwrap();
        client
            .set_read_timeout(std::time::Duration::from_millis(20))
            .unwrap();
        assert_eq!(client.read_json(), Err(DiscordTransportError::Timeout));
        release.send(()).unwrap();
        server.join().unwrap();
    }

    #[test]
    fn ping_returns_control_and_sends_pong() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("ws://{}/", listener.local_addr().unwrap());
        let (release, wait) = std::sync::mpsc::channel();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut socket = accept(stream).unwrap();
            socket.send(Message::Ping(vec![42].into())).unwrap();
            assert_eq!(socket.read().unwrap(), Message::Pong(vec![42].into()));
            wait.recv().unwrap();
        });
        let mut client = DiscordTransport::connect_loopback(&endpoint).unwrap();
        client
            .set_read_timeout(std::time::Duration::from_millis(50))
            .unwrap();
        assert_eq!(client.read_json(), Err(DiscordTransportError::Timeout));
        release.send(()).unwrap();
        server.join().unwrap();
    }

    #[test]
    fn loopback_fixture_rejects_remote_endpoint() {
        assert!(matches!(
            DiscordTransport::connect_loopback("ws://example.com/"),
            Err(DiscordTransportError::InvalidEndpoint)
        ));
    }
}
