//! Transports: the `Transport` trait plus the HTTP implementation.
//! Custom transports (in-process, message buses) implement the
//! trait; the client stays transport-neutral.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use crate::error::FlowerError;

/// Client credentials: a static token or a provider consulted on
/// every attempt. Debug redacts secret material.
#[derive(Clone)]
pub enum Credentials {
    /// A static token, sent as `Authorization: Bearer <token>`.
    Token(String),
    /// Operator credential shape (distinct from the admin token).
    Operator(String),
    /// Provider consulted on every attempt.
    Provider(Arc<dyn Fn() -> Option<String> + Send + Sync>),
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Credentials::Token(_) => write!(f, "Token(***)"),
            Credentials::Operator(_) => write!(f, "Operator(***)"),
            Credentials::Provider(_) => write!(f, "Provider(..)"),
        }
    }
}

impl Credentials {
    /// A static token, sent as `Authorization: Bearer <token>`.
    pub fn token(token: impl Into<String>) -> Self {
        Credentials::Token(token.into())
    }

    /// An operator credential shape.
    pub fn operator(token: impl Into<String>) -> Self {
        Credentials::Operator(token.into())
    }

    /// A provider consulted on every attempt.
    pub fn from_fn<F>(provider: F) -> Self
    where
        F: Fn() -> Option<String> + Send + Sync + 'static,
    {
        Credentials::Provider(Arc::new(provider))
    }

    /// Resolve the current header value, if any.
    pub(crate) fn header(&self) -> Option<String> {
        match self {
            Credentials::Token(token) | Credentials::Operator(token) => {
                Some(format!("Bearer {token}"))
            }
            Credentials::Provider(provider) => provider().map(|token| format!("Bearer {token}")),
        }
    }
}

/// A transport-neutral HTTP response.
#[derive(Clone, Debug)]
pub struct TransportResponse {
    /// HTTP status code.
    pub status: u16,
    /// Parsed `Retry-After` in milliseconds, if any.
    pub retry_after_ms: Option<u64>,
    /// Response body bytes.
    pub body: Vec<u8>,
}

/// The part of an HTTP refusal known before reading its body.
#[derive(Clone, Copy, Debug)]
pub struct Refusal {
    /// HTTP status code.
    pub status: u16,
    /// Parsed `Retry-After` in milliseconds, if any.
    pub retry_after_ms: Option<u64>,
}

/// A stream of body chunks.
pub type ByteStream =
    std::pin::Pin<Box<dyn futures_util::Stream<Item = Result<Vec<u8>, FlowerError>> + Send>>;

/// Empty chunks are neither progress nor EOF. Yield so the caller's timeout
/// can fire even when a transport keeps returning them without blocking.
pub(crate) async fn next_chunk(stream: &mut ByteStream) -> Option<Result<Vec<u8>, FlowerError>> {
    use futures_util::StreamExt;
    loop {
        match stream.next().await {
            Some(Ok(chunk)) if chunk.is_empty() => tokio::task::yield_now().await,
            next => return next,
        }
    }
}

/// A streaming response: status and headers now, body chunks later.
pub struct StreamResponse {
    /// HTTP status code.
    pub status: u16,
    /// Parsed `Retry-After` in milliseconds, if any.
    pub retry_after_ms: Option<u64>,
    /// Body chunks.
    pub body: ByteStream,
}

/// Response headers a transport reports: lowercase names. The HTTP
/// transport reports Flower's own (`x-flower-*`) and `server-timing`,
/// where the answering member's time went.
pub type Headers = Vec<(String, String)>;

const VERSION_HEADER: &str = "x-flower-protocol-version";

// Older endpoints can omit this header. An explicit version must be
// unambiguous. A mutation may already have committed, so a mismatch is a
// response decode failure (unknown execution), not a preflight refusal.
fn check_version<'a>(
    mut versions: impl Iterator<Item = &'a str>,
    expected: u32,
) -> Result<(), FlowerError> {
    if let Some(version) = versions.next() {
        if versions.next().is_some() {
            return Err(FlowerError::Decode(format!(
                "duplicate {VERSION_HEADER} header"
            )));
        }
        if version != expected.to_string() {
            return Err(FlowerError::Decode(format!(
                "expected Flower protocol {expected}, received {version:?}"
            )));
        }
    }
    Ok(())
}

pub(crate) fn check_protocol(headers: &Headers, expected: u32) -> Result<(), FlowerError> {
    check_version(
        headers
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case(VERSION_HEADER))
            .map(|(_, value)| value.as_str()),
        expected,
    )
}

// Discovery checks the header against the peer's advertised version in
// the body. Every other call requires the protocol this client implements.
pub(crate) fn is_discovery_reply(path: &str, status: u16) -> bool {
    path == "/v1/protocol" && status == 200
}

/// A client transport: POST and GET returning raw responses, plus
/// streaming POST for watches and streaming GET for sync.
#[async_trait::async_trait]
pub trait Transport: Send + Sync {
    /// POST JSON bytes to a path.
    async fn post(
        &self,
        path: &str,
        body: &[u8],
        credentials: Option<&Credentials>,
    ) -> Result<TransportResponse, FlowerError>;

    /// POST with extra request headers, reporting the response's
    /// `x-flower-*` headers too: the staleness bound and report of
    /// replica-local queries, and the leader's URL for routing by
    /// leader. The default rejects nonempty headers: implementations must
    /// preserve them or explicitly refuse the requested guarantees.
    async fn post_with_headers(
        &self,
        path: &str,
        body: &[u8],
        credentials: Option<&Credentials>,
        headers: &[(&'static str, String)],
    ) -> Result<(TransportResponse, Headers), FlowerError> {
        require_headers(headers)?;
        Ok((self.post(path, body, credentials).await?, Headers::new()))
    }

    /// GET a path, including any query string.
    async fn get(
        &self,
        path: &str,
        credentials: Option<&Credentials>,
    ) -> Result<TransportResponse, FlowerError>;

    /// GET with extra request headers (the caller's deadline), reporting
    /// the response's `x-flower-*` headers too. The default rejects nonempty
    /// headers rather than discarding the caller's deadline.
    async fn get_with_headers(
        &self,
        path: &str,
        credentials: Option<&Credentials>,
        headers: &[(&'static str, String)],
    ) -> Result<(TransportResponse, Headers), FlowerError> {
        require_headers(headers)?;
        Ok((self.get(path, credentials).await?, Headers::new()))
    }

    /// One unary attempt, GET for no body and POST otherwise. Transports
    /// that receive headers separately can report a non-200 status and its
    /// Retry-After (milliseconds) after checking the protocol version and
    /// before waiting for the body. The caller only uses this information
    /// if reading the body is interrupted.
    async fn unary_with_headers(
        &self,
        path: &str,
        body: Option<&[u8]>,
        credentials: Option<&Credentials>,
        headers: &[(&'static str, String)],
        _refusal: &mut Option<Refusal>,
    ) -> Result<(TransportResponse, Headers), FlowerError> {
        match body {
            Some(body) => {
                self.post_with_headers(path, body, credentials, headers)
                    .await
            }
            None => self.get_with_headers(path, credentials, headers).await,
        }
    }

    /// GET with request headers, streaming the response to a replica.
    /// Existing transports can return a single owned chunk. Preserve
    /// the request headers, including the caller's timeout, either way.
    /// Validate any advertised protocol version before returning the stream.
    async fn get_stream_with_headers(
        &self,
        path: &str,
        credentials: Option<&Credentials>,
        headers: &[(&'static str, String)],
    ) -> Result<StreamResponse, FlowerError> {
        let (response, returned) = self.get_with_headers(path, credentials, headers).await?;
        check_protocol(&returned, flower_protocol::VERSION)?;
        Ok(StreamResponse {
            status: response.status,
            retry_after_ms: response.retry_after_ms,
            body: Box::pin(futures_util::stream::iter([Ok(response.body)])),
        })
    }

    /// POST JSON bytes to a path and answer the response as a chunk
    /// stream (watches). Transport failures surface here; status mapping
    /// is the caller's job, since bodies stream. Check the protocol version
    /// and successful response media type before handing off the body.
    async fn post_stream(
        &self,
        path: &str,
        body: &[u8],
        credentials: Option<&Credentials>,
    ) -> Result<StreamResponse, FlowerError>;
}

/// The request header carrying a unary call's remaining time in whole
/// milliseconds: the server need not queue or evaluate a call after its
/// caller gave up, and may refuse it early under load.
pub const TIMEOUT_HEADER: &str = "x-flower-timeout-ms";

fn require_headers(headers: &[(&'static str, String)]) -> Result<(), FlowerError> {
    if headers.is_empty() {
        return Ok(());
    }
    Err(FlowerError::Unsupported(
        "transport must implement header-preserving requests".into(),
    ))
}

/// Plain-HTTP protocol choice. HTTPS always negotiates by ALPN,
/// preferring HTTP/2.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Protocol {
    /// HTTP/1.1 over plain TCP, for proxies and servers that don't
    /// speak h2c.
    Http1,
    /// HTTP/2 over plain TCP with prior knowledge (h2c, default), as
    /// Flower serves it beside HTTP/1.1 on one port: calls multiplex
    /// over the pooled connections.
    #[default]
    H2c,
}

/// HTTP/2 flow-control windows for one lane, in bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Windows {
    /// Per stream.
    pub stream: u32,
    /// Per connection.
    pub connection: u32,
}

/// [`HttpTransport`] settings. Every timeout is explicit.
#[derive(Clone, Debug)]
pub struct TransportOptions {
    /// Plain-HTTP protocol; HTTPS negotiates by ALPN.
    pub protocol: Protocol,
    /// Unary connection pools per origin, used round-robin. Over
    /// HTTP/2 each pool multiplexes calls over one connection; over
    /// HTTP/1.1 it keeps one connection per call in flight. Default 1.
    pub connections: usize,
    /// Watch connection pools to start with, separate from unary
    /// ones, so unread watches never hold the flow-control window or
    /// the connections unary calls need. Default 1.
    pub watch_connections: usize,
    /// Open watches one watch pool carries before the lane opens
    /// another. Over HTTP/2 every watch is a stream on its pool's one
    /// connection, and a server stops a connection's streams at its
    /// limit (hyper's default is 200), where a further watch would
    /// wait for one to close. Default 100, which also keeps a full
    /// pool's unread watches inside its connection window.
    pub watch_streams: usize,
    /// TCP and TLS connect deadline. Default 10 s.
    pub connect_timeout: Duration,
    /// Close connections idle this long. Default 30 s.
    pub pool_idle_timeout: Duration,
    /// Extra PEM root files for HTTPS, merged with the platform's
    /// verifier. An unreadable file, or one holding no certificate,
    /// fails [`HttpTransport::with_options`].
    pub ca_files: Vec<PathBuf>,
    /// Extra PEM roots, as bytes.
    pub ca_pem: Vec<Vec<u8>>,
    /// Trust only the extra roots, not the platform's. Default false.
    pub roots_only: bool,
    /// Unary lane windows. Default 2 MiB per stream, 5 MiB per
    /// connection.
    pub unary_windows: Windows,
    /// Watch lane windows. Default 256 KiB per stream and 32 MiB per
    /// connection: up to 128 unread watches before one watch
    /// connection stalls.
    pub watch_windows: Windows,
    /// HTTP/2 PING interval, also while idle. Default none.
    pub keep_alive: Option<Duration>,
}

impl Default for TransportOptions {
    fn default() -> Self {
        TransportOptions {
            protocol: Protocol::H2c,
            connections: 1,
            watch_connections: 1,
            watch_streams: 100,
            connect_timeout: Duration::from_secs(10),
            pool_idle_timeout: Duration::from_secs(30),
            ca_files: Vec::new(),
            ca_pem: Vec::new(),
            roots_only: false,
            unary_windows: Windows {
                stream: 2 * 1024 * 1024,
                connection: 5 * 1024 * 1024,
            },
            watch_windows: Windows {
                stream: 256 * 1024,
                connection: 32 * 1024 * 1024,
            },
            keep_alive: None,
        }
    }
}

impl TransportOptions {
    /// Direct Flower connection: multiplexed h2c, or ALPN over TLS.
    pub fn direct() -> Self {
        Self::default()
    }

    /// Proxy-facing connection: HTTP/1.1 for plain HTTP, ALPN over TLS.
    pub fn proxy() -> Self {
        Self::default().protocol(Protocol::Http1)
    }
    /// Default options.
    pub fn new() -> Self {
        TransportOptions::default()
    }

    /// Set the plain-HTTP protocol.
    pub fn protocol(mut self, protocol: Protocol) -> Self {
        self.protocol = protocol;
        self
    }

    /// Set the unary connection pools per origin.
    pub fn connections(mut self, connections: usize) -> Self {
        self.connections = connections;
        self
    }

    /// Set the watch connection pools per origin.
    pub fn watch_connections(mut self, connections: usize) -> Self {
        self.watch_connections = connections;
        self
    }

    /// Set the open watches one watch pool carries.
    pub fn watch_streams(mut self, streams: usize) -> Self {
        self.watch_streams = streams;
        self
    }

    /// Set the connect deadline.
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Trust the PEM roots in this file too.
    pub fn ca_file(mut self, path: impl Into<PathBuf>) -> Self {
        self.ca_files.push(path.into());
        self
    }

    /// Trust these PEM roots too.
    pub fn ca_pem(mut self, pem: impl Into<Vec<u8>>) -> Self {
        self.ca_pem.push(pem.into());
        self
    }

    /// Trust only the extra roots.
    pub fn roots_only(mut self, only: bool) -> Self {
        self.roots_only = only;
        self
    }

    /// Set the HTTP/2 keep-alive PING interval.
    pub fn keep_alive(mut self, interval: Duration) -> Self {
        self.keep_alive = Some(interval);
        self
    }
}

/// Connection pools: unary ones used round-robin, watch ones filled up
/// to `watch_streams` open watches each and added as they fill.
#[derive(Debug)]
struct Lanes {
    unary: Vec<reqwest::Client>,
    watch: Mutex<Vec<WatchPool>>,
    next_unary: AtomicUsize,
    /// Builds another watch pool.
    settings: PoolSettings,
}

/// A watch pool and the watches open on it.
#[derive(Debug)]
struct WatchPool {
    client: reqwest::Client,
    open: Arc<AtomicUsize>,
}

/// One open watch; dropping it frees its place in its pool.
struct OpenWatch(Arc<AtomicUsize>);

impl Drop for OpenWatch {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Lanes {
    /// The next unary pool.
    fn unary(&self) -> &reqwest::Client {
        &self.unary[self.next_unary.fetch_add(1, Ordering::Relaxed) % self.unary.len()]
    }

    /// The least loaded watch pool with room, or a new one when every
    /// pool is full, with the watch's place in it.
    fn watch(&self) -> Result<(reqwest::Client, OpenWatch), FlowerError> {
        let mut pools = self
            .watch
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        let least = pools
            .iter()
            .min_by_key(|pool| pool.open.load(Ordering::Relaxed))
            .filter(|pool| pool.open.load(Ordering::Relaxed) < self.settings.options.watch_streams);
        let pool = match least {
            Some(pool) => pool,
            None => {
                pools.push(WatchPool {
                    client: self.settings.build(self.settings.options.watch_windows)?,
                    open: Arc::new(AtomicUsize::new(0)),
                });
                pools.last().expect("just pushed")
            }
        };
        pool.open.fetch_add(1, Ordering::Relaxed);
        Ok((pool.client.clone(), OpenWatch(pool.open.clone())))
    }
}

/// Everything a pool is built from.
#[derive(Debug)]
struct PoolSettings {
    options: TransportOptions,
    tls: bool,
    roots: Vec<reqwest::Certificate>,
}

impl PoolSettings {
    /// A pool with the given flow-control windows.
    fn build(&self, windows: Windows) -> Result<reqwest::Client, FlowerError> {
        let options = &self.options;
        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(options.connect_timeout)
            .pool_idle_timeout(options.pool_idle_timeout)
            .http2_initial_stream_window_size(windows.stream)
            .http2_initial_connection_window_size(windows.connection);
        if let Some(interval) = options.keep_alive {
            builder = builder
                .http2_keep_alive_interval(interval)
                .http2_keep_alive_while_idle(true);
        }
        if self.tls {
            builder = if options.roots_only {
                builder.tls_certs_only(self.roots.clone())
            } else {
                builder.tls_certs_merge(self.roots.clone())
            };
        } else {
            builder = match options.protocol {
                Protocol::Http1 => builder.http1_only(),
                Protocol::H2c => builder.http2_prior_knowledge(),
            };
        }
        builder
            .build()
            .map_err(|error| FlowerError::Transport(error.to_string()))
    }
}

/// The HTTP transport over `reqwest`: HTTP/1.1 or h2c over plain TCP
/// ([`Protocol`]), h2 or HTTP/1.1 by ALPN over TLS (rustls with the
/// platform verifier plus extra roots), pooled connections per lane.
///
/// Requests carry no total timeout: callers bound each attempt
/// themselves (the client's per-attempt timeout, the watcher's stall
/// detection), so a transport-wide cap never silently overrides a
/// longer per-call timeout. Clones share connections.
#[derive(Clone, Debug)]
pub struct HttpTransport {
    base_url: String,
    options: TransportOptions,
    lanes: Arc<Lanes>,
}

impl HttpTransport {
    /// Dial `base_url` (scheme plus authority, no trailing slash) with
    /// default options. `connect_timeout` bounds connection
    /// establishment only.
    pub fn new(
        base_url: impl Into<String>,
        connect_timeout: Duration,
    ) -> Result<Self, FlowerError> {
        Self::with_options(
            base_url,
            TransportOptions::default().connect_timeout(connect_timeout),
        )
    }

    /// Dial `base_url` (an `http://` or `https://` URL without
    /// credentials) with explicit options.
    pub fn with_options(
        base_url: impl Into<String>,
        options: TransportOptions,
    ) -> Result<Self, FlowerError> {
        let base_url = base_url.into();
        let tls = validate_url(&base_url)?;
        if options.connections == 0 || options.watch_connections == 0 || options.watch_streams == 0
        {
            return Err(FlowerError::Transport(
                "connections and watch streams must be at least 1".to_string(),
            ));
        }
        let settings = PoolSettings {
            roots: if tls { roots(&options)? } else { Vec::new() },
            tls,
            options: options.clone(),
        };
        let watch = (0..options.watch_connections)
            .map(|_| {
                Ok(WatchPool {
                    client: settings.build(options.watch_windows)?,
                    open: Arc::new(AtomicUsize::new(0)),
                })
            })
            .collect::<Result<_, FlowerError>>()?;
        let lanes = Lanes {
            unary: (0..options.connections)
                .map(|_| settings.build(options.unary_windows))
                .collect::<Result<_, _>>()?,
            watch: Mutex::new(watch),
            next_unary: AtomicUsize::new(0),
            settings,
        };
        Ok(HttpTransport {
            base_url,
            options,
            lanes: Arc::new(lanes),
        })
    }

    /// The base URL this transport dials.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// The options this transport was built with.
    pub fn options(&self) -> &TransportOptions {
        &self.options
    }

    async fn send_unary(
        &self,
        mut request: reqwest::RequestBuilder,
        headers: &[(&'static str, String)],
        attempt: Option<(&str, &mut Option<Refusal>)>,
    ) -> Result<(TransportResponse, Headers), FlowerError> {
        for (name, value) in headers {
            request = request.header(*name, value);
        }
        let page = attempt
            .as_ref()
            .is_some_and(|(path, _)| *path == "/v1/page");
        let mut response = request.send().await.map_err(request_error)?;
        let status = response.status().as_u16();
        let retry_after_ms = retry_after(response.headers());
        let headers = response
            .headers()
            .iter()
            .filter(|(name, _)| {
                name.as_str().starts_with("x-flower-") || name.as_str() == "server-timing"
            })
            .filter_map(|(name, value)| {
                let value = match value.to_str() {
                    Ok(value) => value,
                    Err(_) if name == VERSION_HEADER => "",
                    Err(_) => return None,
                };
                Some((name.as_str().to_string(), value.to_string()))
            })
            .collect();
        if let Some((path, refusal)) = attempt
            && !is_discovery_reply(path, status)
        {
            // A stalled body must not turn a known protocol mismatch into
            // a retryable timeout, even when the status was 200.
            check_protocol(&headers, flower_protocol::VERSION)?;
            if status != 200 {
                *refusal = Some(Refusal {
                    status,
                    retry_after_ms,
                });
            }
        }
        let body = if page {
            let read = async {
                let mut body = Vec::new();
                while let Some(chunk) = response.chunk().await.map_err(request_error)? {
                    if chunk.len() > flower_protocol::pagination::MAX_PAGE_BYTES - body.len() {
                        return Err(FlowerError::Decode(
                            "page response exceeds its byte limit".into(),
                        ));
                    }
                    body.extend_from_slice(&chunk);
                }
                Ok(body)
            };
            // A broken detail body cannot turn an established denial into a retryable read.
            match read.await {
                Ok(body) => body,
                Err(_) if matches!(status, 401 | 403) => Vec::new(),
                Err(error) => return Err(error),
            }
        } else {
            response
                .bytes()
                .await
                .map_err(|error| FlowerError::Transport(error.to_string()))?
                .to_vec()
        };
        Ok((
            TransportResponse {
                status,
                retry_after_ms,
                body,
            },
            headers,
        ))
    }

    /// A POST on the unary lane.
    fn post_request(
        &self,
        path: &str,
        body: &[u8],
        credentials: Option<&Credentials>,
    ) -> reqwest::RequestBuilder {
        let url = format!("{}{path}", self.base_url);
        let mut request = self
            .lanes
            .unary()
            .post(url)
            .header("content-type", "application/json")
            .body(body.to_vec());
        if let Some(header) = credentials.and_then(|creds| creds.header()) {
            request = request.header("authorization", header);
        }
        request
    }

    /// A GET on the given pool.
    fn get_request(
        &self,
        client: &reqwest::Client,
        path: &str,
        credentials: Option<&Credentials>,
    ) -> reqwest::RequestBuilder {
        let url = format!("{}{path}", self.base_url);
        let mut request = client.get(url);
        if let Some(header) = credentials.and_then(|creds| creds.header()) {
            request = request.header("authorization", header);
        }
        request
    }
}

#[async_trait::async_trait]
impl Transport for HttpTransport {
    async fn post(
        &self,
        path: &str,
        body: &[u8],
        credentials: Option<&Credentials>,
    ) -> Result<TransportResponse, FlowerError> {
        Ok(self
            .post_with_headers(path, body, credentials, &[])
            .await?
            .0)
    }

    async fn post_with_headers(
        &self,
        path: &str,
        body: &[u8],
        credentials: Option<&Credentials>,
        headers: &[(&'static str, String)],
    ) -> Result<(TransportResponse, Headers), FlowerError> {
        let request = self.post_request(path, body, credentials);
        self.send_unary(request, headers, None).await
    }

    async fn get(
        &self,
        path: &str,
        credentials: Option<&Credentials>,
    ) -> Result<TransportResponse, FlowerError> {
        Ok(self.get_with_headers(path, credentials, &[]).await?.0)
    }

    async fn get_with_headers(
        &self,
        path: &str,
        credentials: Option<&Credentials>,
        headers: &[(&'static str, String)],
    ) -> Result<(TransportResponse, Headers), FlowerError> {
        let request = self.get_request(self.lanes.unary(), path, credentials);
        self.send_unary(request, headers, None).await
    }

    async fn unary_with_headers(
        &self,
        path: &str,
        body: Option<&[u8]>,
        credentials: Option<&Credentials>,
        headers: &[(&'static str, String)],
        refusal: &mut Option<Refusal>,
    ) -> Result<(TransportResponse, Headers), FlowerError> {
        let request = match body {
            Some(body) => self.post_request(path, body, credentials),
            None => self.get_request(self.lanes.unary(), path, credentials),
        };
        self.send_unary(request, headers, Some((path, refusal)))
            .await
    }

    async fn get_stream_with_headers(
        &self,
        path: &str,
        credentials: Option<&Credentials>,
        headers: &[(&'static str, String)],
    ) -> Result<StreamResponse, FlowerError> {
        let mut request = self.get_request(self.lanes.unary(), path, credentials);
        for (name, value) in headers {
            request = request.header(*name, value);
        }
        stream_response(request.send().await.map_err(request_error)?, None)
    }

    async fn post_stream(
        &self,
        path: &str,
        body: &[u8],
        credentials: Option<&Credentials>,
    ) -> Result<StreamResponse, FlowerError> {
        let (pool, open) = self.lanes.watch()?;
        let mut request = pool
            .post(format!("{}{path}", self.base_url))
            .header("content-type", "application/json")
            .header("accept", "text/event-stream")
            .body(body.to_vec());
        if let Some(header) = credentials.and_then(|creds| creds.header()) {
            request = request.header("authorization", header);
        }
        stream_response(request.send().await.map_err(request_error)?, Some(open))
    }
}

fn stream_response(
    response: reqwest::Response,
    open: Option<OpenWatch>,
) -> Result<StreamResponse, FlowerError> {
    use futures_util::StreamExt;
    let headers = response.headers();
    check_version(
        headers
            .get_all(VERSION_HEADER)
            .iter()
            .map(|value| value.to_str().unwrap_or_default()),
        flower_protocol::VERSION,
    )?;
    // A proxy can answer 200 with a landing page. Treating that as a
    // clean SSE EOF would immediately reconnect to the same page forever.
    if open.is_some() && response.status() == 200 {
        let media_type = headers
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next());
        if !media_type.is_some_and(|ty| ty.trim().eq_ignore_ascii_case("text/event-stream")) {
            return Err(FlowerError::Decode(
                "watch requires a text/event-stream response".into(),
            ));
        }
    }
    Ok(StreamResponse {
        status: response.status().as_u16(),
        retry_after_ms: retry_after(response.headers()),
        body: response
            .bytes_stream()
            .map(move |chunk| {
                // A watch holds its place until its body is dropped.
                let _open = &open;
                chunk.map(|bytes| bytes.to_vec()).map_err(request_error)
            })
            .boxed(),
    })
}

/// Map a failed send: timeouts stay timeouts, everything else is a
/// transport failure with its causes (TLS verification, a refused
/// connection, a protocol error) spelled out.
fn request_error(error: reqwest::Error) -> FlowerError {
    if error.is_timeout() {
        return FlowerError::Timeout;
    }
    let mut message = error.to_string();
    let mut source = std::error::Error::source(&error);
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    FlowerError::Transport(message)
}

/// Whether `url` is HTTPS; refuses other schemes and URLs carrying
/// credentials.
fn validate_url(url: &str) -> Result<bool, FlowerError> {
    let invalid = || {
        FlowerError::Transport(format!(
            "{url}: the HTTP transport needs an http:// or https:// URL without credentials"
        ))
    };
    let parsed = reqwest::Url::parse(url).map_err(|_| invalid())?;
    let tls = match parsed.scheme() {
        "http" => false,
        "https" => true,
        _ => return Err(invalid()),
    };
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(invalid());
    }
    Ok(tls)
}

/// The extra PEM roots the options name.
fn roots(options: &TransportOptions) -> Result<Vec<reqwest::Certificate>, FlowerError> {
    let parse = |pem: &[u8], origin: &str| {
        let certificates = reqwest::Certificate::from_pem_bundle(pem).map_err(|error| {
            FlowerError::Transport(format!("invalid PEM roots in {origin}: {error}"))
        })?;
        if certificates.is_empty() {
            return Err(FlowerError::Transport(format!(
                "no PEM certificates in {origin}"
            )));
        }
        Ok(certificates)
    };
    let mut roots = Vec::new();
    for pem in &options.ca_pem {
        roots.extend(parse(pem, "ca_pem")?);
    }
    for path in &options.ca_files {
        let pem = std::fs::read(path).map_err(|error| {
            FlowerError::Transport(format!("cannot read CA file {}: {error}", path.display()))
        })?;
        roots.extend(parse(&pem, &path.display().to_string())?);
    }
    Ok(roots)
}

/// A gateway can express Retry-After as either delay seconds or an HTTP date.
fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let text = headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim();
    retry_after_ms(text, SystemTime::now())
}

fn retry_after_ms(text: &str, now: SystemTime) -> Option<u64> {
    if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) {
        return Some(text.parse::<u64>().unwrap_or(u64::MAX).saturating_mul(1000));
    }
    let deadline = httpdate::parse_http_date(text).ok()?;
    let wait = deadline.duration_since(now).unwrap_or_default();
    Some(
        wait.as_nanos()
            .div_ceil(1_000_000)
            .try_into()
            .unwrap_or(u64::MAX),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_preserves_the_full_wait_for_dates_and_seconds() {
        let now = httpdate::parse_http_date("Tue, 01 Dec 2026 00:00:00 GMT").unwrap()
            + Duration::from_nanos(1);
        for date in [
            "Tue, 01 Dec 2026 00:00:02 GMT",
            "Tuesday, 01-Dec-26 00:00:02 GMT",
            "Tue Dec  1 00:00:02 2026",
        ] {
            assert_eq!(retry_after_ms(date, now), Some(2000));
            assert_eq!(retry_after_ms(date, now + Duration::from_secs(3)), Some(0));
        }
        assert_eq!(retry_after_ms("2", now), Some(2000));
        assert_eq!(retry_after_ms("18446744073709551616", now), Some(u64::MAX));
        for invalid in ["", "+1", "1.5", "tomorrow"] {
            assert_eq!(retry_after_ms(invalid, now), None);
        }
    }
}
