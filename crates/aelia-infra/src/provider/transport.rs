use aelia_domain::ProviderError;
use std::io::{Read, Write};
use std::time::Duration;

/// Deliberately tiny HTTP/1.1 JSON transport for local fixture probes.
/// Production remote routes need TLS, bounded streaming and cancellation;
/// this adapter boundary refuses to start a remote call unless explicitly configured.
pub trait ProviderTransport {
    fn post_json(&self, path: &str, body: &serde_json::Value) -> Result<serde_json::Value, String>;
    /// GET variant (operation polling). Default fails closed so fakes that
    /// only model POST cannot silently satisfy a GET contract.
    fn get_json(&self, _path: &str) -> Result<serde_json::Value, String> {
        Err("GET not supported by this transport".into())
    }
}

pub struct HttpTransport {
    base_url: String,
    api_key: String,
    timeout: Duration,
}

impl HttpTransport {
    pub fn new(base_url: String, api_key: String) -> Result<Self, ProviderError> {
        if !(base_url.starts_with("http://") || base_url.starts_with("https://"))
            || api_key.is_empty()
        {
            return Err(ProviderError::InvalidRequest);
        }
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_owned(),
            api_key,
            timeout: Duration::from_secs(45),
        })
    }
}

impl HttpTransport {
    fn request_json(
        &self,
        method: &str,
        path: &str,
        body: Option<&serde_json::Value>,
    ) -> Result<serde_json::Value, String> {
        if path.starts_with("http://") || path.starts_with("https://") || path.contains('\\') {
            return Err("invalid provider path".into());
        }
        let url_path = format!(
            "{}{}",
            self.base_url.trim_end_matches('/'),
            if path.starts_with('/') {
                path.to_owned()
            } else {
                format!("/{path}")
            }
        );
        let mut stream = if let Some(rest) = url_path.strip_prefix("http://") {
            let host_port = rest.split('/').next().unwrap_or_default();
            let mut parts = host_port.rsplitn(2, ':');
            let port = parts
                .next()
                .and_then(|p| p.parse::<u16>().ok())
                .unwrap_or(80);
            let host = parts.next().unwrap_or(host_port);
            std::net::TcpStream::connect((host, port)).map_err(|e| e.to_string())?
        } else if url_path.starts_with("https://") {
            return Err("HTTPS requires the production TLS transport".into());
        } else {
            return Err("invalid provider URL".into());
        };
        stream
            .set_read_timeout(Some(self.timeout))
            .map_err(|e| e.to_string())?;
        stream
            .set_write_timeout(Some(self.timeout))
            .map_err(|e| e.to_string())?;
        let payload = body
            .map(serde_json::to_vec)
            .transpose()
            .map_err(|e| e.to_string())?;
        let payload = payload.as_deref().unwrap_or(b"");
        let host = self.base_url.split('/').nth(2).unwrap_or_default();
        let request_path = {
            let after_host = url_path.splitn(4, '/').collect::<Vec<_>>();
            if after_host.len() >= 4 {
                format!("/{}", after_host[3..].join("/"))
            } else {
                "/".into()
            }
        };
        let request = format!(
            "{method} {request_path} HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nAccept: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            self.api_key,
            payload.len()
        );
        stream
            .write_all(request.as_bytes())
            .map_err(|e| e.to_string())?;
        stream.write_all(payload).map_err(|e| e.to_string())?;
        let mut response = Vec::new();
        stream
            .read_to_end(&mut response)
            .map_err(|e| e.to_string())?;
        let text = String::from_utf8_lossy(&response);
        let Some((head, body)) = text.split_once("\r\n\r\n") else {
            return Err("malformed HTTP response".into());
        };
        if !head.starts_with("HTTP/1.1 200") && !head.starts_with("HTTP/1.0 200") {
            return Err("provider HTTP error".into());
        }
        serde_json::from_str(body).map_err(|e| e.to_string())
    }
}

impl ProviderTransport for HttpTransport {
    fn post_json(&self, path: &str, body: &serde_json::Value) -> Result<serde_json::Value, String> {
        self.request_json("POST", path, Some(body))
    }
    fn get_json(&self, path: &str) -> Result<serde_json::Value, String> {
        self.request_json("GET", path, None)
    }
}

pub fn resolve_secret(reference: &aelia_domain::SecretRef) -> Option<String> {
    match reference {
        aelia_domain::SecretRef::Env(name) => std::env::var(name).ok().filter(|v| !v.is_empty()),
        aelia_domain::SecretRef::File(path) => std::fs::read_to_string(path)
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty()),
        aelia_domain::SecretRef::Unavailable => None,
    }
}
