//! The `http.request` operator: one HTTP request.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::TryStreamExt;
use heddle_sdk::{
    ConnSlot, Connection, Connections, NodeRun, Operator, OperatorError, OperatorSpec, Outcome,
};
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use serde_json::Value;
use tokio::io::AsyncWriteExt;

pub(crate) const KIND: &str = "http.request";

const SLOTS: &[ConnSlot] = &[ConnSlot::optional("default", &["http"])];

/// The most response body published as the `body` output. Outputs are capped
/// per node (64 KiB by default), so a larger body belongs in a file:
/// `save_to`.
const MAX_BODY_OUTPUT: usize = 32 * 1024;

/// How long to wait for a TCP and TLS connection. The whole request is
/// bounded by the node's `timeout`.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Parameters for `http.request`.
#[derive(Debug, Clone, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HttpRequestParams {
    /// `GET` (the default), `POST`, `PUT`, `PATCH`, `DELETE` or `HEAD`.
    #[serde(default = "default_method")]
    pub method: String,
    /// With a connection: a path joined to its `base_url`, or left out when
    /// `base_url` is the whole endpoint. Without one: an absolute `http` or
    /// `https` URL.
    #[serde(default)]
    pub url: Option<String>,
    /// Request headers.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Query string parameters.
    #[serde(default)]
    pub query: BTreeMap<String, Value>,
    /// A JSON request body. Sets `Content-Type: application/json`.
    #[serde(default)]
    pub json: Option<Value>,
    /// A text request body. Not allowed together with `json`.
    #[serde(default)]
    pub body: Option<String>,
    /// Write the response body to this file instead of publishing it. Parent
    /// directories are created.
    #[serde(default)]
    pub save_to: Option<String>,
    /// Statuses that count as success. Defaults to any 2xx.
    #[serde(default)]
    pub expect_status: Vec<u16>,
}

fn default_method() -> String {
    "GET".into()
}

/// Sends one request. 5xx, 408, 429 and connection errors are transient;
/// any other status outside `expect_status` is permanent. Publishes `status`
/// and either `body` (parsed JSON or text) or, with `save_to`, `file` and
/// `bytes`.
#[derive(Debug)]
pub struct HttpRequest {
    method: Method,
    url: String,
    params: HttpRequestParams,
    conn: Option<Connection>,
}

#[async_trait]
impl Operator for HttpRequest {
    type Params = HttpRequestParams;

    fn spec() -> OperatorSpec {
        OperatorSpec::action(
            KIND,
            "Send one HTTP request; publishes status and the body, or writes the body to a file",
        )
        .with_connections(SLOTS)
    }

    fn build(p: HttpRequestParams, conns: &Connections) -> Result<Self, OperatorError> {
        let method = Method::from_bytes(p.method.to_ascii_uppercase().as_bytes())
            .map_err(|_| OperatorError::config(format!("`{}` is not an HTTP method", p.method)))?;
        if p.json.is_some() && p.body.is_some() {
            return Err(OperatorError::config("set `json` or `body`, not both"));
        }
        if let Some(code) = p.expect_status.iter().find(|c| !(100..=599).contains(*c)) {
            return Err(OperatorError::config(format!(
                "expect_status {code} is not an HTTP status"
            )));
        }
        let conn = conns.optional("default").cloned();
        let url = resolve_url(conn.as_ref(), p.url.as_deref())?;
        Ok(HttpRequest {
            method,
            url,
            params: p,
            conn,
        })
    }

    async fn run(&self, ctx: &NodeRun) -> Result<Outcome, OperatorError> {
        tokio::select! {
            r = self.send(ctx) => r,
            _ = ctx.cancel.cancelled() => Err(OperatorError::Cancelled),
        }
    }
}

heddle_sdk::register!(HttpRequest);

impl HttpRequest {
    async fn send(&self, ctx: &NodeRun) -> Result<Outcome, OperatorError> {
        let p = &self.params;
        let mut req = client(self.conn.is_some())?.request(self.method.clone(), &self.url);
        if !p.query.is_empty() {
            let pairs: Vec<(&str, String)> = p
                .query
                .iter()
                .map(|(k, v)| {
                    (
                        k.as_str(),
                        v.as_str().map_or_else(|| v.to_string(), str::to_string),
                    )
                })
                .collect();
            req = req.query(&pairs);
        }
        if let Some(conn) = &self.conn {
            if let Some(token) = conn.secret("bearer") {
                req = req.bearer_auth(token.expose());
            }
            if let Some(key) = conn.secret("api_key") {
                let header = conn.str_field("api_key_header").unwrap_or("X-API-Key");
                req = req.header(header, key.expose());
            }
            if let Some(Value::Object(headers)) = conn.field("headers") {
                for (k, v) in headers {
                    if let Some(v) = v.as_str() {
                        req = req.header(k.as_str(), v);
                    }
                }
            }
        }
        for (k, v) in &p.headers {
            req = req.header(k.as_str(), v.as_str());
        }
        if let Some(json) = &p.json {
            req = req.json(json);
        } else if let Some(body) = &p.body {
            req = req.body(body.clone());
        }

        ctx.log.info(format!("{} {}", self.method, self.url));
        let resp = req.send().await.map_err(request_error)?;
        let status = resp.status();
        ctx.outputs.set("status", status.as_u16())?;
        ctx.log.info(format!("response {status}"));

        if self.conn.is_some() && status.is_redirection() && !self.status_ok(status) {
            if let Some(target) = redirect_target(&resp) {
                return Err(OperatorError::permanent(format!(
                    "{} {} redirected to {target}, another host; a request with a connection \
                     follows redirects only on the connection's own host",
                    self.method, self.url
                )));
            }
        }
        if !self.status_ok(status) {
            // A short excerpt of the body usually says why.
            let text = resp.text().await.unwrap_or_default();
            let excerpt: String = text.chars().take(500).collect();
            let msg = format!("{} {} returned {status}: {excerpt}", self.method, self.url);
            return Err(if is_transient_status(status) {
                OperatorError::transient(msg)
            } else {
                OperatorError::permanent(msg)
            });
        }

        match &p.save_to {
            Some(path) => {
                let path = PathBuf::from(path);
                if let Some(parent) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
                    tokio::fs::create_dir_all(parent).await?;
                }
                let mut file = tokio::fs::File::create(&path).await.map_err(|e| {
                    OperatorError::permanent(format!("cannot create {}: {e}", path.display()))
                })?;
                let mut stream = resp.bytes_stream();
                let mut bytes = 0u64;
                while let Some(chunk) = stream.try_next().await.map_err(request_error)? {
                    bytes += chunk.len() as u64;
                    file.write_all(&chunk).await?;
                }
                file.flush().await?;
                ctx.log
                    .info(format!("wrote {bytes} bytes to {}", path.display()));
                ctx.outputs.set("file", path.display().to_string())?;
                ctx.outputs.set("bytes", bytes)?;
            }
            None => {
                let is_json = resp
                    .headers()
                    .get(reqwest::header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|ct| ct.contains("json"));
                let bytes = resp.bytes().await.map_err(request_error)?;
                ctx.outputs.set("body", body_output(&bytes, is_json, ctx))?;
            }
        }
        Ok(Outcome::Success)
    }

    fn status_ok(&self, status: StatusCode) -> bool {
        if self.params.expect_status.is_empty() {
            status.is_success()
        } else {
            self.params.expect_status.contains(&status.as_u16())
        }
    }
}

/// The body as an output: parsed JSON when the server says it is JSON and it
/// parses, otherwise text, cut to [`MAX_BODY_OUTPUT`] with a warning.
fn body_output(bytes: &[u8], is_json: bool, ctx: &NodeRun) -> Value {
    if bytes.len() > MAX_BODY_OUTPUT {
        ctx.log.warn(format!(
            "response body is {} bytes; publishing the first {MAX_BODY_OUTPUT} as text (use save_to for the whole body)",
            bytes.len()
        ));
        let cut = String::from_utf8_lossy(&bytes[..MAX_BODY_OUTPUT]);
        return Value::String(cut.into_owned());
    }
    if is_json {
        if let Ok(v) = serde_json::from_slice(bytes) {
            return v;
        }
    }
    Value::String(String::from_utf8_lossy(bytes).into_owned())
}

/// Join `url` to the connection's `base_url`. With a connection an absolute
/// `url` is refused: the connection's credentials must not be sent to another
/// host.
fn resolve_url(conn: Option<&Connection>, url: Option<&str>) -> Result<String, OperatorError> {
    let absolute = |u: &str| u.starts_with("http://") || u.starts_with("https://");
    let joined = match (conn, url) {
        (Some(conn), url) => {
            let base = conn.text("base_url").ok_or_else(|| {
                OperatorError::config(format!("connection `{}` has no `base_url`", conn.name()))
            })?;
            match url {
                Some(u) if absolute(u) => {
                    return Err(OperatorError::config(
                        "`url` must be a path when the node has a connection; it is joined to the connection's base_url",
                    ))
                }
                Some(u) if !u.is_empty() => {
                    format!("{}/{}", base.trim_end_matches('/'), u.trim_start_matches('/'))
                }
                _ => base.to_string(),
            }
        }
        (None, Some(u)) if absolute(u) => u.to_string(),
        (None, Some(_)) => {
            return Err(OperatorError::config(
                "`url` must be an absolute http or https URL when the node has no connection",
            ))
        }
        (None, None) => {
            return Err(OperatorError::config(
                "`url` is required when the node has no connection",
            ))
        }
    };
    let parsed = reqwest::Url::parse(&joined)
        .map_err(|e| OperatorError::config(format!("invalid url: {e}")))?;
    // A path such as `//other.example/x` or `@other.example` must not move
    // the request, and the connection's credentials, to another host.
    if let Some(conn) = conn {
        let base = conn.text("base_url").unwrap_or_default();
        let base = reqwest::Url::parse(base).map_err(|e| {
            OperatorError::config(format!(
                "connection `{}`: invalid base_url: {e}",
                conn.name()
            ))
        })?;
        if !same_origin(&parsed, &base) {
            return Err(OperatorError::config(format!(
                "`url` joined to connection `{}`'s base_url points to another host",
                conn.name()
            )));
        }
    }
    Ok(joined)
}

/// The scheme, host and port a redirect response points to, if it points to
/// another origin than the request's.
fn redirect_target(resp: &reqwest::Response) -> Option<String> {
    let location = resp
        .headers()
        .get(reqwest::header::LOCATION)?
        .to_str()
        .ok()?;
    let target = resp.url().join(location).ok()?;
    if same_origin(&target, resp.url()) {
        return None;
    }
    let port = target.port().map(|p| format!(":{p}")).unwrap_or_default();
    Some(format!(
        "{}://{}{port}",
        target.scheme(),
        target.host_str()?
    ))
}

fn is_transient_status(status: StatusCode) -> bool {
    status.is_server_error()
        || status == StatusCode::REQUEST_TIMEOUT
        || status == StatusCode::TOO_MANY_REQUESTS
}

/// Errors before a status arrives (connect, TLS, timeout, a reset) are
/// transient; a request that cannot be built is permanent.
fn request_error(e: reqwest::Error) -> OperatorError {
    // reqwest puts the URL in its messages; secrets in it are masked when the
    // error leaves the operator.
    if e.is_builder() {
        OperatorError::permanent(e)
    } else {
        OperatorError::transient(e)
    }
}

/// Redirects followed before a request fails, as in reqwest's default
/// policy.
const MAX_REDIRECTS: usize = 10;

/// Whether two URLs have the same scheme, host and port.
fn same_origin(a: &reqwest::Url, b: &reqwest::Url) -> bool {
    a.scheme() == b.scheme()
        && a.host_str() == b.host_str()
        && a.port_or_known_default() == b.port_or_known_default()
}

/// The process's HTTP clients: they hold the connection pools and the TLS
/// configuration.
///
/// A request with a connection uses a client that follows a redirect only to
/// the scheme, host and port of the request's URL. reqwest drops
/// `Authorization` and `Cookie` on a redirect to another host but keeps every
/// other header, so following one would send the connection's API key and
/// fixed headers to whatever host the redirect names. A request without a
/// connection carries no credentials and follows redirects anywhere.
fn client(with_connection: bool) -> Result<&'static reqwest::Client, OperatorError> {
    static OPEN: OnceLock<Result<reqwest::Client, String>> = OnceLock::new();
    static SAME_ORIGIN: OnceLock<Result<reqwest::Client, String>> = OnceLock::new();
    let build = |policy: reqwest::redirect::Policy| {
        // reqwest is built without a bundled crypto provider; ring is
        // installed here unless the process already installed one.
        let _ = rustls::crypto::ring::default_provider().install_default();
        reqwest::Client::builder()
            .connect_timeout(CONNECT_TIMEOUT)
            .user_agent(concat!("heddle/", env!("CARGO_PKG_VERSION")))
            .redirect(policy)
            .build()
            .map_err(|e| e.to_string())
    };
    let client = if with_connection {
        SAME_ORIGIN.get_or_init(|| {
            build(reqwest::redirect::Policy::custom(|attempt| {
                let first = attempt.previous()[0].clone();
                if !same_origin(attempt.url(), &first) {
                    attempt.stop()
                } else if attempt.previous().len() > MAX_REDIRECTS {
                    attempt.error("too many redirects")
                } else {
                    attempt.follow()
                }
            }))
        })
    } else {
        OPEN.get_or_init(|| build(reqwest::redirect::Policy::limited(MAX_REDIRECTS)))
    };
    client
        .as_ref()
        .map_err(|e| OperatorError::config(format!("cannot create the HTTP client: {e}")))
}

#[cfg(test)]
mod tests;
