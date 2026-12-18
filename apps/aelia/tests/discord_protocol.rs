use aelia_infra::platform::discord::bot::protocol::{
    DiscordProtocol, ProtocolAction, ProtocolError,
};
use serde_json::json;

#[test]
fn hello_identifies_and_ready_enables_resume() {
    let mut protocol = DiscordProtocol::new();
    assert_eq!(
        protocol
            .receive(&json!({"op":10,"d":{"heartbeat_interval":1000}}), 10)
            .unwrap(),
        ProtocolAction::Identify
    );
    assert_eq!(
        protocol
            .receive(
                &json!({"op":0,"t":"READY","s":4,"d":{"session_id":"session"}}),
                11
            )
            .unwrap(),
        ProtocolAction::Ready
    );
    assert_eq!(
        protocol.receive(&json!({"op":1,"d":null}), 12).unwrap(),
        ProtocolAction::Heartbeat(Some(4))
    );
    protocol.disconnected();
    assert_eq!(
        protocol
            .receive(&json!({"op":10,"d":{"heartbeat_interval":1000}}), 20)
            .unwrap(),
        ProtocolAction::Resume {
            session_id: "session".into(),
            sequence: 4
        }
    );
}

#[test]
fn ready_is_only_accepted_after_identify() {
    let mut protocol = DiscordProtocol::new();
    let ready = json!({"op":0,"t":"READY","s":4,"d":{"session_id":"session"}});
    assert_eq!(
        protocol.receive(&ready, 0),
        Err(ProtocolError::InvalidFrame)
    );
    protocol
        .receive(&json!({"op":10,"d":{"heartbeat_interval":1000}}), 1)
        .unwrap();
    assert_eq!(protocol.receive(&ready, 2), Ok(ProtocolAction::Ready));
    assert_eq!(
        protocol.receive(&ready, 3),
        Err(ProtocolError::InvalidFrame)
    );
    protocol.disconnected();
    protocol
        .receive(&json!({"op":10,"d":{"heartbeat_interval":1000}}), 4)
        .unwrap();
    assert_eq!(
        protocol.receive(&ready, 5),
        Err(ProtocolError::InvalidFrame)
    );
}

#[test]
fn dispatch_before_ready_is_rejected() {
    let mut protocol = DiscordProtocol::new();
    protocol
        .receive(&json!({"op":10,"d":{"heartbeat_interval":1000}}), 0)
        .unwrap();
    assert!(
        protocol
            .receive(&json!({"op":0,"t":"MESSAGE_CREATE","s":1,"d":{}}), 1)
            .is_err()
    );
}

#[test]
fn resumed_session_accepts_dispatches_after_resumed_event() {
    let mut protocol = DiscordProtocol::new();
    protocol
        .receive(&json!({"op":10,"d":{"heartbeat_interval":1000}}), 0)
        .unwrap();
    protocol
        .receive(
            &json!({"op":0,"t":"READY","s":4,"d":{"session_id":"session"}}),
            1,
        )
        .unwrap();
    protocol.disconnected();
    protocol
        .receive(&json!({"op":10,"d":{"heartbeat_interval":1000}}), 2)
        .unwrap();
    assert!(
        protocol
            .receive(&json!({"op":0,"t":"MESSAGE_CREATE","s":5,"d":{}}), 3)
            .is_err()
    );
    assert!(matches!(
        protocol.receive(&json!({"op":0,"t":"RESUMED","s":5,"d":{}}), 4),
        Ok(ProtocolAction::Dispatch { .. })
    ));
    protocol.accept_dispatch().unwrap();
    assert!(matches!(
        protocol.receive(&json!({"op":0,"t":"MESSAGE_CREATE","s":6,"d":{}}), 5),
        Ok(ProtocolAction::Dispatch { .. })
    ));
}

#[test]
fn resumable_invalid_session_preserves_session() {
    let mut protocol = DiscordProtocol::new();
    protocol
        .receive(&json!({"op":10,"d":{"heartbeat_interval":1000}}), 0)
        .unwrap();
    protocol
        .receive(
            &json!({"op":0,"t":"READY","s":4,"d":{"session_id":"session"}}),
            1,
        )
        .unwrap();
    assert_eq!(
        protocol.receive(&json!({"op":9,"d":true}), 2).unwrap(),
        ProtocolAction::Reconnect
    );
    assert_eq!(
        protocol
            .receive(&json!({"op":10,"d":{"heartbeat_interval":1000}}), 3)
            .unwrap(),
        ProtocolAction::Resume {
            session_id: "session".into(),
            sequence: 4
        }
    );
}

#[test]
fn dispatch_is_not_acknowledged_until_caller_accepts_it() {
    let mut protocol = DiscordProtocol::new();
    protocol
        .receive(&json!({"op":10,"d":{"heartbeat_interval":1000}}), 10)
        .unwrap();
    protocol
        .receive(
            &json!({"op":0,"t":"READY","s":4,"d":{"session_id":"session"}}),
            11,
        )
        .unwrap();
    assert_eq!(
        protocol
            .receive(
                &json!({"op":0,"t":"MESSAGE_CREATE","s":5,"d":{"id":"1"}}),
                12
            )
            .unwrap(),
        ProtocolAction::Dispatch {
            name: "MESSAGE_CREATE".into(),
            sequence: 5,
            data: json!({"id":"1"})
        }
    );
    assert_eq!(
        protocol.receive(&json!({"op":0,"t":"MESSAGE_CREATE","s":6,"d":{}}), 13),
        Err(ProtocolError::PendingDispatch)
    );
    let action = ProtocolAction::Dispatch {
        name: "MESSAGE_CREATE".into(),
        sequence: 5,
        data: json!({"content":"sensitive test content"}),
    };
    assert!(!format!("{action:?}").contains("sensitive test content"));
    protocol.disconnected();
    assert_eq!(
        protocol
            .receive(&json!({"op":10,"d":{"heartbeat_interval":1000}}), 20)
            .unwrap(),
        ProtocolAction::Resume {
            session_id: "session".into(),
            sequence: 4
        }
    );
}
