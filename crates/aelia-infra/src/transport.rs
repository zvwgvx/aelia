use aelia_domain::ProviderError;
use reqwest::{Method, StatusCode, Url, blocking::Client};
use std::io::{self, Read};
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeleteTransportError {
    Retryable,
    DocumentNotFound,
    Unverified,
}

pub trait ProviderTransport {
    fn post_json(&self, path: &str, body: &serde_json::Value) -> Result<serde_json::Value, String>;
    fn post_json_bounded(
        &self,
        _path: &str,
        _body: &serde_json::Value,
        _timeout: Duration,
    ) -> Result<serde_json::Value, String> {
        Err("per-request deadline not supported by this transport".into())
    }
    /// GET variant (operation polling). Default fails closed so fakes that
    /// only model POST cannot silently satisfy a GET contract.
    fn get_json(&self, _path: &str) -> Result<serde_json::Value, String> {
        Err("GET not supported by this transport".into())
    }
    fn get_delete_target_json(
        &self,
        _path: &str,
    ) -> Result<serde_json::Value, DeleteTransportError> {
        Err(DeleteTransportError::Unverified)
    }
    fn delete_json(&self, _path: &str) -> Result<serde_json::Value, DeleteTransportError> {
        Err(DeleteTransportError::Unverified)
    }
}

const MAX_JSON_BYTES: u64 = 2 * 1024 * 1024;
const MAX_ERROR_BYTES: u64 = 4 * 1024;

struct RequestError {
    message: &'static str,
    retryable: bool,
    document_not_found: bool,
}

impl From<RequestError> for DeleteTransportError {
    fn from(error: RequestError) -> Self {
        if error.retryable {
            Self::Retryable
        } else if error.document_not_found {
            Self::DocumentNotFound
        } else {
            Self::Unverified
        }
    }
}

impl From<&'static str> for RequestError {
    fn from(message: &'static str) -> Self {
        Self {
            message,
            retryable: false,
            document_not_found: false,
        }
    }
}

#[derive(Clone)]
pub struct HttpTransport {
    base_url: Url,
    authorization: reqwest::header::HeaderValue,
    client: Client,
    timeout: Duration,
}

impl HttpTransport {
    pub fn new(base_url: String, api_key: String) -> Result<Self, ProviderError> {
        Self::with_deadline(base_url, api_key, Duration::from_secs(5))
    }

    pub fn with_deadline(
        base_url: String,
        api_key: String,
        timeout: Duration,
    ) -> Result<Self, ProviderError> {
        if api_key.is_empty() || api_key.len() > 8192 {
            return Err(ProviderError::InvalidRequest);
        }
        Self::with_authorization(&base_url, &format!("Bearer {api_key}"), timeout)
    }

    pub(crate) fn with_authorization(
        base_url: &str,
        authorization: &str,
        timeout: Duration,
    ) -> Result<Self, ProviderError> {
        let base_url = Url::parse(base_url).map_err(|_| ProviderError::InvalidRequest)?;
        let loopback = base_url.host_str().is_some_and(|host| {
            host.trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
        });
        if !matches!(base_url.scheme(), "http" | "https")
            || base_url.host().is_none()
            || (base_url.scheme() == "http" && !loopback)
            || !base_url.username().is_empty()
            || base_url.password().is_some()
            || base_url.fragment().is_some()
            || base_url.query().is_some()
            || authorization.is_empty()
            || authorization.len() > 8_208
            || timeout.is_zero()
        {
            return Err(ProviderError::InvalidRequest);
        }
        let mut authorization = reqwest::header::HeaderValue::from_str(authorization)
            .map_err(|_| ProviderError::InvalidRequest)?;
        authorization.set_sensitive(true);
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(timeout.min(Duration::from_secs(3)))
            .timeout(timeout)
            .build()
            .map_err(|_| ProviderError::Unavailable)?;
        Ok(Self {
            base_url,
            authorization,
            client,
            timeout,
        })
    }

    fn request_json(
        &self,
        method: Method,
        path: &str,
        body: Option<&serde_json::Value>,
        timeout: Duration,
    ) -> Result<serde_json::Value, RequestError> {
        if timeout.is_zero() {
            return Err("provider deadline reached".into());
        }
        let started = std::time::Instant::now();
        if !path.starts_with('/')
            || path.starts_with("//")
            || path.contains(['\\', '\r', '\n', '?', '#'])
            || path.split('/').any(|segment| matches!(segment, "." | ".."))
        {
            return Err("invalid provider path".into());
        }
        let url = Url::parse(&format!(
            "{}{path}",
            self.base_url.as_str().trim_end_matches('/')
        ))
        .map_err(|_| "invalid provider path")?;
        if url.origin() != self.base_url.origin() {
            return Err("invalid provider origin".into());
        }
        let is_read = method == Method::GET;
        let mut request = self
            .client
            .request(method, url)
            .header(reqwest::header::AUTHORIZATION, self.authorization.clone())
            .header(reqwest::header::ACCEPT, "application/json");
        if let Some(body) = body {
            let bytes = serde_json::to_vec(body).map_err(|_| "invalid provider request")?;
            if bytes.len() as u64 > MAX_JSON_BYTES {
                return Err("provider request too large".into());
            }
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(bytes);
        }
        let remaining = timeout.min(self.timeout).saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Err("provider deadline reached".into());
        }
        let response = request
            .timeout(remaining)
            .send()
            .map_err(|error| RequestError {
                message: "provider transport failed",
                retryable: error.is_timeout() || (error.is_connect() && transient_io(&error)),
                document_not_found: false,
            })?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            let mut error = RequestError::from("provider resource not found");
            if is_read && path.contains("/documents/") {
                error.document_not_found = read_json(response, MAX_ERROR_BYTES)
                    .is_ok_and(|value| value == serde_json::json!({"detail":"Document not found"}));
            }
            return Err(error);
        }
        if !status.is_success() {
            return Err(RequestError {
                message: "provider HTTP error",
                retryable: matches!(
                    status,
                    StatusCode::REQUEST_TIMEOUT
                        | StatusCode::TOO_MANY_REQUESTS
                        | StatusCode::BAD_GATEWAY
                        | StatusCode::SERVICE_UNAVAILABLE
                        | StatusCode::GATEWAY_TIMEOUT
                ),
                document_not_found: false,
            });
        }
        read_json(response, MAX_JSON_BYTES)
    }
}

fn read_json(
    response: reqwest::blocking::Response,
    max_bytes: u64,
) -> Result<serde_json::Value, RequestError> {
    if response
        .content_length()
        .is_some_and(|length| length > max_bytes)
    {
        return Err("provider response too large".into());
    }
    let mut bytes = Vec::new();
    response
        .take(max_bytes + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| RequestError {
            message: "provider read failed",
            retryable: transient_io(&error),
            document_not_found: false,
        })?;
    if bytes.len() as u64 > max_bytes {
        return Err("provider response too large".into());
    }
    if bytes.is_empty() {
        return Ok(serde_json::Value::Null);
    }
    serde_json::from_slice(&bytes).map_err(|_| "invalid provider JSON".into())
}

fn transient_io(mut error: &(dyn std::error::Error + 'static)) -> bool {
    loop {
        if error.downcast_ref::<io::Error>().is_some_and(|error| {
            matches!(
                error.kind(),
                io::ErrorKind::ConnectionRefused
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::TimedOut
            )
        }) {
            return true;
        }
        match error.source() {
            Some(source) => error = source,
            None => return false,
        }
    }
}

impl ProviderTransport for HttpTransport {
    fn post_json(&self, path: &str, body: &serde_json::Value) -> Result<serde_json::Value, String> {
        self.request_json(Method::POST, path, Some(body), self.timeout)
            .map_err(|error| error.message.into())
    }
    fn post_json_bounded(
        &self,
        path: &str,
        body: &serde_json::Value,
        timeout: Duration,
    ) -> Result<serde_json::Value, String> {
        self.request_json(Method::POST, path, Some(body), timeout)
            .map_err(|error| error.message.into())
    }
    fn get_json(&self, path: &str) -> Result<serde_json::Value, String> {
        self.request_json(Method::GET, path, None, self.timeout)
            .map_err(|error| error.message.into())
    }
    fn get_delete_target_json(
        &self,
        path: &str,
    ) -> Result<serde_json::Value, DeleteTransportError> {
        self.request_json(Method::GET, path, None, self.timeout)
            .map_err(Into::into)
    }
    fn delete_json(&self, path: &str) -> Result<serde_json::Value, DeleteTransportError> {
        self.request_json(Method::DELETE, path, None, self.timeout)
            .map_err(Into::into)
    }
}

pub fn resolve_secret(reference: &aelia_domain::SecretRef) -> Option<String> {
    const MAX_SECRET_BYTES: u64 = 8192;
    let value = match reference {
        aelia_domain::SecretRef::Env(name) => std::env::var(name).ok()?,
        aelia_domain::SecretRef::File(path) => read_secret_file(path, MAX_SECRET_BYTES, false)?
            .trim()
            .to_owned(),
        aelia_domain::SecretRef::JsonEnv { path, name } => {
            let text = read_secret_file(path, 64 * 1024, true)?;
            let data: serde_json::Value = serde_json::from_str(&text).ok()?;
            data.get("env")?.get(name)?.as_str()?.to_owned()
        }
        aelia_domain::SecretRef::Unavailable => return None,
    };
    (!value.is_empty() && value.len() as u64 <= MAX_SECRET_BYTES).then_some(value)
}

fn read_secret_file(path: &str, limit: u64, require_private: bool) -> Option<String> {
    let metadata = std::fs::symlink_metadata(path).ok()?;
    if !metadata.is_file() || metadata.len() > limit {
        return None;
    }
    let file = std::fs::File::open(path).ok()?;
    let opened = file.metadata().ok()?;
    if !opened.is_file() {
        return None;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        if metadata.dev() != opened.dev()
            || metadata.ino() != opened.ino()
            || require_private
                && (opened.mode() & 0o077 != 0 || !std::path::Path::new(path).is_absolute())
        {
            return None;
        }
    }
    #[cfg(not(unix))]
    if require_private {
        return None;
    }
    let mut text = String::new();
    file.take(limit + 1).read_to_string(&mut text).ok()?;
    (text.len() as u64 <= limit).then_some(text)
}

#[cfg(all(test, unix))]
mod secret_tests {
    use super::resolve_secret;
    use aelia_domain::SecretRef;
    use std::{fs, io::Write, os::unix::fs::PermissionsExt};

    #[test]
    fn protected_json_environment_reference_resolves_only_the_named_string() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        write!(
            file,
            "{}",
            serde_json::json!({"env":{"KEY":"fixture-value","OTHER":42}})
        )
        .unwrap();
        let reference = |path: &std::path::Path, name: &str| SecretRef::JsonEnv {
            path: path.to_str().unwrap().into(),
            name: name.into(),
        };
        assert_eq!(
            resolve_secret(&reference(file.path(), "KEY")).as_deref(),
            Some("fixture-value")
        );
        assert_eq!(resolve_secret(&reference(file.path(), "OTHER")), None);
        let dir = tempfile::tempdir().unwrap();
        let link = dir.path().join("link");
        std::os::unix::fs::symlink(file.path(), &link).unwrap();
        assert_eq!(resolve_secret(&reference(&link, "KEY")), None);
        fs::set_permissions(file.path(), fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(resolve_secret(&reference(file.path(), "KEY")), None);
    }
}
