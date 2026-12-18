use super::*;
use http_body_util::{BodyExt, Full, Limited, combinators::UnsyncBoxBody};
use hyper::{Request, Response, body::Incoming, header::RETRY_AFTER};
use hyper_util::rt::{TokioIo, TokioTimer};
use std::{
    net::{Ipv4Addr, SocketAddrV4, TcpListener},
    thread,
};
use subtle::ConstantTimeEq;
use tokio::sync::oneshot;

#[cfg(test)]
mod tests;

pub(super) type Body = UnsyncBoxBody<Bytes, std::io::Error>;

pub(super) fn full(bytes: Bytes) -> Body {
    Full::new(bytes)
        .map_err(|never| match never {})
        .boxed_unsync()
}

pub(super) fn reply(status: StatusCode, content_type: &'static str, body: Body) -> Response<Body> {
    Response::builder()
        .status(status)
        .header(CONTENT_TYPE, content_type)
        .header("cache-control", "no-store")
        .body(body)
        .expect("fixed response headers")
}

pub(super) fn error_response(error: InferenceFailure, retry_after: Option<u64>) -> Response<Body> {
    let status = error
        .upstream_status
        .and_then(|code| StatusCode::from_u16(code).ok())
        .filter(|s| s.is_client_error() || s.is_server_error())
        .unwrap_or(match error.kind {
            Kind::Authentication => StatusCode::UNAUTHORIZED,
            Kind::UnconfiguredRoute => StatusCode::NOT_FOUND,
            Kind::InvalidRequest => StatusCode::BAD_REQUEST,
            Kind::UnsupportedCapability => StatusCode::UNPROCESSABLE_ENTITY,
            Kind::DisclosureNotAllowed => StatusCode::FORBIDDEN,
            Kind::Busy => StatusCode::SERVICE_UNAVAILABLE,
            Kind::Timeout => StatusCode::GATEWAY_TIMEOUT,
            _ => StatusCode::BAD_GATEWAY,
        });
    let body = json!({"error":{"message":error.detail, "type":label(error.kind), "code":label(error.kind),
        "upstream_status":error.upstream_status, "may_have_executed":error.may_have_executed}});
    let mut response = reply(status, "application/json", full(body.to_string().into()));
    if let Some(seconds) = retry_after {
        response.headers_mut().insert(RETRY_AFTER, seconds.into());
    }
    response
}

pub fn ephemeral_caller_key() -> Result<String, getrandom::Error> {
    let mut random = [0u8; 32];
    getrandom::fill(&mut random)?;
    Ok(random.iter().map(|byte| format!("{byte:02x}")).collect())
}

pub struct GatewayIngress {
    caller: InferenceCaller,
    route: RouteId,
    key: String,
}

impl GatewayIngress {
    pub fn new(caller: InferenceCaller, route: RouteId, key: String) -> Result<Self, &'static str> {
        if key.len() < 32 || key.len() > 256 || !key.bytes().all(|b| b.is_ascii_graphic()) {
            return Err("gateway caller key must be 32–256 printable ASCII bytes without spaces");
        }
        Ok(Self { caller, route, key })
    }
}

pub struct GatewayEndpoint {
    library: Arc<LlmGateway>,
    address: SocketAddrV4,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl GatewayEndpoint {
    pub fn start(
        gateway: LlmGateway,
        port: u16,
        ingress: Vec<GatewayIngress>,
    ) -> std::io::Result<Self> {
        let mut routes = BTreeMap::new();
        for entry in ingress {
            if entry.route == RouteId::CognitiveDecision
                || !gateway.routes.contains_key(&entry.route)
                || routes
                    .values()
                    .any(|other: &GatewayIngress| other.key == entry.key)
                || routes.insert(entry.caller.as_str(), entry).is_some()
            {
                return Err(std::io::Error::other(
                    "invalid or duplicate gateway caller binding",
                ));
            }
        }
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port))?;
        listener.set_nonblocking(true)?;
        let std::net::SocketAddr::V4(address) = listener.local_addr()? else {
            unreachable!()
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let (stop, mut stopped) = oneshot::channel();
        let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        let routes = Arc::new(routes);
        let library = Arc::new(gateway);
        let gateway = library.clone();
        let thread = thread::Builder::new().name("aelia-llm-gateway".into()).spawn(move || {
            runtime.block_on(async move {
                let Ok(listener) = tokio::net::TcpListener::from_std(listener) else { return; };
                loop {
                    let accepted = tokio::select! { _ = &mut stopped => break, accepted = listener.accept() => accepted };
                    let Ok((stream, _)) = accepted else { break; };
                    let Ok(permit) = slots.clone().try_acquire_owned() else { continue; };
                    let routes = routes.clone();
                    let gateway = gateway.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        let service = hyper::service::service_fn(move |request| serve_request(request, gateway.clone(), routes.clone()));
                        let _ = hyper::server::conn::http1::Builder::new()
                            .keep_alive(false).timer(TokioTimer::new())
                            .header_read_timeout(Duration::from_secs(5))
                            .serve_connection(TokioIo::new(stream), service).await;
                    });
                }
            });
        })?;
        Ok(Self {
            library,
            address,
            stop: Some(stop),
            thread: Some(thread),
        })
    }

    pub fn library(&self) -> Arc<LlmGateway> {
        self.library.clone()
    }

    pub fn base_url(&self, caller: InferenceCaller) -> String {
        format!("http://{}/{}/v1", self.address, caller.as_str())
    }
}

impl Drop for GatewayEndpoint {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

async fn serve_request(
    request: Request<Incoming>,
    gateway: Arc<LlmGateway>,
    routes: Arc<BTreeMap<&'static str, GatewayIngress>>,
) -> Result<Response<Body>, std::convert::Infallible> {
    let uri = request.uri();
    let entry = uri
        .path()
        .strip_prefix('/')
        .and_then(|p| p.strip_suffix("/v1/chat/completions"))
        .and_then(|p| routes.get(p));
    let Some(entry) = entry.filter(|_| {
        request.method() == hyper::Method::POST
            && uri.query().is_none()
            && uri.authority().is_none()
    }) else {
        return Ok(error_response(
            failure(Kind::UnconfiguredRoute, "completion endpoint not found"),
            None,
        ));
    };
    let authorized = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|h| h.as_bytes().strip_prefix(b"Bearer "))
        .is_some_and(|token| bool::from(token.ct_eq(entry.key.as_bytes())));
    if !authorized || request.headers().get_all(AUTHORIZATION).iter().count() != 1 {
        return Ok(error_response(
            failure(Kind::Authentication, "gateway caller authentication failed"),
            None,
        ));
    }
    if request
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .is_none_or(|t| t.split(';').next() != Some("application/json"))
    {
        return Ok(error_response(
            failure(Kind::InvalidRequest, "expected a JSON completion request"),
            None,
        ));
    }
    let body = tokio::time::timeout(
        Duration::from_secs(10),
        Limited::new(request.into_body(), MAX_BODY).collect(),
    )
    .await;
    Ok(match body {
        Ok(Ok(bytes)) => {
            gateway
                .dispatch(entry.caller, entry.route, bytes.to_bytes())
                .await
        }
        _ => error_response(
            failure(
                Kind::InvalidRequest,
                "incomplete or oversized completion request",
            ),
            None,
        ),
    })
}
