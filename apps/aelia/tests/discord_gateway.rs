use aelia_infra::platform::discord::bot::gateway::{GatewayAction, GatewayError, GatewayState};

#[test]
fn heartbeat_requires_ack_and_reconnects_when_it_is_missing() {
    let mut gateway = GatewayState::new();
    assert_eq!(gateway.hello(10, 100).unwrap(), GatewayAction::Identify);
    assert_eq!(gateway.heartbeat_due(109).unwrap(), None);
    assert_eq!(
        gateway.heartbeat_due(110).unwrap(),
        Some(GatewayAction::Heartbeat(None))
    );
    assert_eq!(
        gateway.heartbeat_due(120).unwrap(),
        Some(GatewayAction::Reconnect)
    );
}

#[test]
fn resume_requires_session_and_sequence_and_ack_allows_next_heartbeat() {
    let mut gateway = GatewayState::new();
    gateway.hello(5, 10).unwrap();
    gateway.ready("session".into(), 7).unwrap();
    gateway.dispatch(8).unwrap();
    assert_eq!(
        gateway.heartbeat_due(15).unwrap(),
        Some(GatewayAction::Heartbeat(Some(8)))
    );
    gateway.heartbeat_ack().unwrap();
    assert_eq!(
        gateway.heartbeat_due(20).unwrap(),
        Some(GatewayAction::Heartbeat(Some(8)))
    );
    gateway.disconnected();
    assert_eq!(
        gateway.hello(5, 30).unwrap(),
        GatewayAction::Resume {
            session_id: "session".into(),
            sequence: 8
        }
    );
}

#[test]
fn resume_action_debug_does_not_expose_session() {
    let action = GatewayAction::Resume {
        session_id: "private-session".into(),
        sequence: 10,
    };
    assert!(!format!("{action:?}").contains("private-session"));
}

#[test]
fn invalid_session_clears_resume_and_sequence_regression_is_rejected() {
    let mut gateway = GatewayState::new();
    gateway.hello(5, 0).unwrap();
    gateway.ready("session".into(), 10).unwrap();
    assert_eq!(gateway.dispatch(9), Err(GatewayError::SequenceRegression));
    gateway.invalid_session();
    assert_eq!(gateway.hello(5, 10).unwrap(), GatewayAction::Identify);
}
