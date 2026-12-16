#[path = "support/perception.rs"]
#[allow(dead_code)]
mod fixture;
mod support;

use aelia_domain::{IngressReceipt, Platform};
use serde_json::{Value, json};
use std::{
    net::TcpListener,
    sync::mpsc,
    time::{Duration, Instant},
};
use tungstenite::Message;

#[test]
fn bot_gateway_reconnect_uses_last_admitted_sequence_and_normalizes_only_allowed_dm() {
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
    let endpoint = format!("ws://{}/", listener.local_addr().unwrap());
    let (completed, resume_receipt) = mpsc::sync_channel(1);
    let server = std::thread::spawn(move || {
        let accept = || {
            let until = Instant::now() + Duration::from_secs(4);
            listener.set_nonblocking(true).unwrap();
            let stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error)
                        if error.kind() == std::io::ErrorKind::WouldBlock
                            && Instant::now() < until =>
                    {
                        std::thread::sleep(Duration::from_millis(4))
                    }
                    Err(error) => panic!("could not accept loopback gateway: {error}"),
                }
            };
            stream.set_nonblocking(false).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            tungstenite::accept(stream).unwrap()
        };
        let mut socket = accept();
        let send = |socket: &mut tungstenite::WebSocket<_>, value: Value| {
            socket
                .send(Message::Text(value.to_string().into()))
                .unwrap()
        };
        let read = |socket: &mut tungstenite::WebSocket<_>| {
            serde_json::from_str::<Value>(socket.read().unwrap().into_text().unwrap().as_str())
                .unwrap()
        };
        send(
            &mut socket,
            json!({"op":10,"d":{"heartbeat_interval":1000}}),
        );
        assert_eq!(read(&mut socket)["op"], 2);
        send(
            &mut socket,
            json!({"op":0,"s":1,"t":"READY","d":{"session_id":"fixture"}}),
        );
        for (sequence, channel, author) in [(2, "99", "51"), (3, "42", "70"), (4, "42", "51")] {
            send(
                &mut socket,
                json!({"op":0,"s":sequence,"t":"MESSAGE_CREATE","d":{
                "id":sequence.to_string(),"channel_id":channel,"author":{"id":author},"content":"hello"}}),
            );
        }
        send(&mut socket, json!({"op":7,"d":null}));
        let mut socket = accept();
        send(
            &mut socket,
            json!({"op":10,"d":{"heartbeat_interval":1000}}),
        );
        let resume = read(&mut socket);
        assert_eq!(resume["op"], 6);
        assert_eq!(resume["d"]["seq"], 4);
        assert_eq!(resume["d"]["session_id"], "fixture");
        completed.send(()).unwrap();
    });
    let dir = support::private_temp();
    let mut gateway = fixture::gateway(dir.path(), fixture::config());
    let input = fixture::register(&mut gateway, Platform::DiscordBot);
    let denied = fixture::register(&mut gateway, Platform::DiscordSelfbot);
    assert_eq!(
        gateway.register_discord_bot_loopback(&denied, &endpoint, "70", "fixture-token"),
        Err(aelia_domain::IngressError::Invalid)
    );
    gateway
        .register_discord_bot_loopback(&input, &endpoint, "70", "fixture-token")
        .unwrap();
    let (receipt, receipts) = mpsc::sync_channel(4);
    let (control, runner) = gateway
        .start(
            || 100,
            move |_, result| {
                let _ = receipt.try_send(result);
            },
        )
        .unwrap();
    assert_eq!(
        receipts.recv_timeout(Duration::from_secs(2)).unwrap(),
        Ok(IngressReceipt::AcceptedTransient)
    );
    resume_receipt.recv_timeout(Duration::from_secs(4)).unwrap();
    control
        .drain(Instant::now() + Duration::from_millis(250))
        .unwrap();
    let report = runner.join().unwrap();
    server.join().unwrap();
    assert_eq!(report.completed, 1);
    assert!(report.discord_gap_signals >= 1);
}
