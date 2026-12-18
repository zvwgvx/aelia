use aelia_infra::platform::telegram::bot::transport::{TelegramTransport, TransportError};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;

#[test]
fn polls_local_fixture_with_offset_and_parses_updates() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut request = [0; 8192];
        let size = socket.read(&mut request).unwrap();
        let request = String::from_utf8_lossy(&request[..size]);
        assert!(request.starts_with("POST /botfixture-token/getUpdates HTTP/1.1"));
        let body = r#"{"ok":true,"result":[{"update_id":42}]}"#;
        write!(
            socket,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
        .unwrap();
    });
    let transport =
        TelegramTransport::for_loopback_fixture(&format!("http://{address}"), "fixture-token")
            .unwrap();
    let updates = transport.get_updates(Some(41), 0).unwrap();
    assert_eq!(updates[0]["update_id"], 42);
    server.join().unwrap();
}

#[test]
fn fetch_returns_batch_for_reconciliation_without_acknowledging() {
    use aelia_infra::platform::telegram::bot::polling::{PendingAction, PollingState};
    use aelia_infra::platform::telegram::bot::runtime::PollRuntime;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut request = [0; 8192];
        assert!(socket.read(&mut request).unwrap() > 0);
        let body = r#"{"ok":true,"result":[{"update_id":42}]}"#;
        write!(
            socket,
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        )
        .unwrap();
    });
    let transport =
        TelegramTransport::for_loopback_fixture(&format!("http://{address}"), "fixture-token")
            .unwrap();
    let mut runtime = PollRuntime::new(PollingState::restore(None, "bot", 100).unwrap());
    let (updates, action) = runtime.fetch(&transport, || 100, 0).unwrap();
    assert_eq!(updates[0]["update_id"], 42);
    assert_eq!(action, PendingAction::Reconcile(42));
    server.join().unwrap();
}

#[test]
fn failed_transport_releases_in_flight_poll_without_advancing() {
    use aelia_infra::platform::telegram::bot::polling::PollingState;
    use aelia_infra::platform::telegram::bot::runtime::{PollFetchError, PollRuntime};

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        drop(socket);
    });
    let transport =
        TelegramTransport::for_loopback_fixture(&format!("http://{address}"), "fixture-token")
            .unwrap();
    let mut runtime = PollRuntime::new(PollingState::restore(None, "bot", 100).unwrap());
    assert!(matches!(
        runtime.fetch(&transport, || 100, 0),
        Err(PollFetchError::Transport(_))
    ));
    assert_eq!(runtime.begin_poll(101).unwrap(), None);
    server.join().unwrap();
}

#[test]
fn configured_transport_rejects_disabled_wrong_platform_and_missing_secret() {
    use aelia_domain::{Platform, PlatformConfig, SecretRef};
    let mut config = PlatformConfig {
        platform: Platform::TelegramBot,
        account: "bot".into(),
        enabled: false,
        secret_ref: SecretRef::Unavailable,
        allowed_scopes: vec![],
    };
    assert!(matches!(
        TelegramTransport::from_config(&config),
        Err(TransportError::Disabled)
    ));
    config.enabled = true;
    assert!(matches!(
        TelegramTransport::from_config(&config),
        Err(TransportError::InvalidCredential)
    ));
    config.platform = Platform::DiscordBot;
    assert!(matches!(
        TelegramTransport::from_config(&config),
        Err(TransportError::InvalidPlatform)
    ));
}

#[test]
fn configured_transport_resolves_file_secret_without_connecting() {
    use aelia_domain::{Platform, PlatformConfig, SecretRef};
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("token");
    std::fs::write(&path, "fixture-token\n").unwrap();
    let config = PlatformConfig {
        platform: Platform::TelegramBot,
        account: "bot".into(),
        enabled: true,
        secret_ref: SecretRef::File(path.to_str().unwrap().to_owned()),
        allowed_scopes: vec![],
    };
    assert!(TelegramTransport::from_config(&config).is_ok());
}

#[test]
fn webhook_preflight_does_not_delete_or_expose_existing_webhook() {
    let (transport, server) = single_response(
        "getWebhookInfo",
        "200 OK",
        r#"{"ok":true,"result":{"url":"https://webhook.invalid/sensitive-fixture"}}"#,
    );
    assert_eq!(
        transport.verify_polling(),
        Err(TransportError::WebhookConfigured)
    );
    server.join().unwrap();
}

#[test]
fn rate_limit_honors_retry_after_without_exposing_description() {
    let (transport, server) = single_response(
        "getUpdates",
        "429 Too Many Requests",
        r#"{"ok":false,"error_code":429,"description":"fixture-token","parameters":{"retry_after":20}}"#,
    );
    assert_eq!(
        transport.get_updates(None, 0),
        Err(TransportError::RateLimited {
            retry_after_seconds: Some(20)
        })
    );
    server.join().unwrap();
    let error = transport.get_updates(None, 0).unwrap_err();
    assert!(matches!(error, TransportError::RateLimited { .. }));
    assert!(!format!("{error:?}").contains("fixture-token"));
}

fn single_response(
    method: &'static str,
    status: &'static str,
    body: &'static str,
) -> (TelegramTransport, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut request = [0; 8192];
        let size = socket.read(&mut request).unwrap();
        assert!(
            String::from_utf8_lossy(&request[..size])
                .starts_with(&format!("POST /botfixture-token/{method} HTTP/1.1"))
        );
        write!(
            socket,
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
    });
    (
        TelegramTransport::for_loopback_fixture(&format!("http://{address}"), "fixture-token")
            .unwrap(),
        server,
    )
}

#[test]
fn rejects_non_loopback_fixture_endpoint() {
    assert!(matches!(
        TelegramTransport::for_loopback_fixture("http://example.com", "token"),
        Err(TransportError::InvalidEndpoint)
    ));
}
