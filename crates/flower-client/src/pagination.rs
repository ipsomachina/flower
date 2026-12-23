//! Typed, leader-authoritative windows over a declared SQL query.

use std::{marker::PhantomData, sync::Arc, time::Duration};

use flower_protocol::{
    WatchHistory,
    pagination::{
        MAX_CURSOR_BYTES, MAX_PAGE_BYTES, MAX_PAGE_NUMBER, MAX_PAGE_SIZE, PageFields, PageMode,
    },
};
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::time::Instant;

use crate::{
    CancellationToken, Credentials, FlowerClient, FlowerError, RequestOptions,
    client::{Call, Method, decode_result},
    watch::{DeltaStream, Frame, WatchArgs, WatchEvent, WatchOptions},
};

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct PageVersion {
    pub revision: u64,
    pub history: WatchHistory,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct NumberedPage<T> {
    #[serde(flatten)]
    pub version: PageVersion,
    #[serde(flatten)]
    pub window: PageWindow<T>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct PageWindow<T> {
    pub rows: Vec<T>,
    pub total: u64,
    pub page_count: u64,
    pub page: u64,
    pub page_size: u32,
    pub has_previous: bool,
    pub has_next: bool,
}

impl<T> PageWindow<T> {
    fn validate(&self, size: u32, target: u64) -> Result<(), FlowerError> {
        let pages = self.total.div_ceil(u64::from(size));
        let effective = target.min(pages.max(1));
        let visible = (self.total - (effective - 1) * u64::from(size)).min(u64::from(size));
        if self.total > MAX_PAGE_NUMBER
            || self.page_count != pages
            || self.page_size != size
            || self.page != effective
            || self.has_previous != (effective > 1)
            || self.has_next != (effective < pages)
            || self.rows.len() as u64 != visible
        {
            return Err(FlowerError::Decode("inconsistent numbered page".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CursorMode {
    Moving,
    Export,
}

#[derive(Debug, Deserialize)]
pub struct CursorPage<T> {
    pub rows: Vec<T>,
    pub cursor: Option<String>,
    /// An export can publish its staged bytes only after this is true.
    pub done: bool,
    #[serde(flatten)]
    pub version: PageVersion,
}

fn check_size(size: u32) -> Result<(), FlowerError> {
    if !(1..=MAX_PAGE_SIZE).contains(&size) {
        return Err(FlowerError::Unsupported(
            "page size must be in 1..=256".into(),
        ));
    }
    Ok(())
}

// A provider may change accounts during a read or a reconnect. Bind the actual bearer
// sent by this operation and check its owner again before exposing the result.
enum PageIdentity {
    Fixed,
    Provider {
        provider: Arc<dyn Fn() -> Option<String> + Send + Sync>,
        token: Option<String>,
    },
}

impl PageIdentity {
    fn capture(source: Option<&Credentials>) -> Self {
        match source {
            Some(Credentials::Provider(provider)) => Self::Provider {
                provider: provider.clone(),
                token: provider(),
            },
            _ => Self::Fixed,
        }
    }

    fn freeze(&self, credentials: &mut Option<Credentials>) {
        if let Self::Provider { token, .. } = self {
            // An anonymous snapshot must also override the client's provider.
            *credentials = Some(
                token
                    .clone()
                    .map_or_else(|| Credentials::from_fn(|| None), Credentials::token),
            );
        }
    }

    fn verify(&self) -> Result<(), FlowerError> {
        if let Self::Provider { provider, token } = self
            && provider() != *token
        {
            return Err(FlowerError::Auth("page credentials changed".into()));
        }
        Ok(())
    }
}

// Keep the frozen bearer and its live owner together across every page of an export.
struct PageRead {
    options: RequestOptions,
    identity: PageIdentity,
}

impl PageRead {
    fn new(client: &FlowerClient, options: &RequestOptions) -> Self {
        let identity =
            PageIdentity::capture(options.credentials.as_ref().or(client.credentials.as_ref()));
        let mut options = options.clone();
        identity.freeze(&mut options.credentials);
        Self { options, identity }
    }

    fn verify(&self) -> Result<(), FlowerError> {
        self.identity.verify()?;
        if self
            .options
            .cancel
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            return Err(FlowerError::Cancelled);
        }
        Ok(())
    }
}

// Keep the caller's raw JSON numeric literals in the outgoing request.
#[derive(Clone, Serialize)]
struct QueryRequest {
    db: String,
    module: String,
    name: String,
    #[serde(skip)]
    args: Vec<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    credentials: Option<Value>,
}

pub(crate) struct PageRequest {
    call: Arc<QueryRequest>,
    fields: PageFields,
}

impl PageRequest {
    pub(crate) fn encode(&self, deltas: Option<bool>) -> Result<Vec<u8>, FlowerError> {
        #[derive(Serialize)]
        struct Request<'a> {
            #[serde(flatten)]
            call: &'a QueryRequest,
            #[serde(flatten)]
            fields: &'a PageFields,
            #[serde(skip_serializing_if = "Option::is_none")]
            deltas: Option<bool>,
        }
        let mut body = serde_json::to_vec(&Request {
            call: &self.call,
            fields: &self.fields,
            deltas,
        })
        .map_err(|e| FlowerError::Decode(e.to_string()))?;
        // Request is always a nonempty object. Append the already validated
        // argument bytes without reinterpreting numbers or private keys.
        body.pop();
        body.extend_from_slice(br#","args":"#);
        body.extend_from_slice(&self.call.args);
        body.push(b'}');
        Ok(body)
    }
}

// Keep dynamic rows as already-decoded JSON. A nested Value in an arbitrary
// Serde target can reinterpret leading private markers. Refuse ambiguous rows
// in that case, since a changed row would invalidate an inventory export.
fn decode_rows<T: DeserializeOwned + 'static>(value: Value) -> Result<Vec<T>, FlowerError> {
    fn ambiguous(value: &Value) -> bool {
        match value {
            Value::Object(map) => {
                matches!(
                    map.keys().next().map(String::as_str),
                    Some("$serde_json::private::RawValue" | "$serde_json::private::Number")
                ) || map.values().any(ambiguous)
            }
            Value::Array(items) => items.iter().any(ambiguous),
            _ => false,
        }
    }
    let Value::Array(rows) = value else {
        return Err(FlowerError::Decode("page rows must be an array".into()));
    };
    if std::any::TypeId::of::<T>() != std::any::TypeId::of::<Value>() && rows.iter().any(ambiguous)
    {
        return Err(FlowerError::Decode(
            "ambiguous nested serde_json key".into(),
        ));
    }
    rows.into_iter().map(decode_result).collect()
}

#[derive(Deserialize)]
struct WindowMetadata {
    total: u64,
    page_count: u64,
    page: u64,
    page_size: u32,
    has_previous: bool,
    has_next: bool,
}

impl WindowMetadata {
    fn with_rows<T>(self, rows: Vec<T>) -> PageWindow<T> {
        PageWindow {
            rows,
            total: self.total,
            page_count: self.page_count,
            page: self.page,
            page_size: self.page_size,
            has_previous: self.has_previous,
            has_next: self.has_next,
        }
    }
}

#[derive(Deserialize)]
struct WirePage<M> {
    ok: Option<bool>,
    #[serde(deserialize_with = "flower_protocol::json::literal_value")]
    rows: Value,
    history: WatchHistory,
    revision: u64,
    #[serde(flatten)]
    metadata: M,
}

impl<M: DeserializeOwned> WirePage<M> {
    fn decode<T: DeserializeOwned + 'static>(
        bytes: &[u8],
    ) -> Result<(Vec<T>, PageVersion, M), FlowerError> {
        let wire: Self =
            serde_json::from_slice(bytes).map_err(|e| FlowerError::Decode(e.to_string()))?;
        if wire.ok == Some(false) {
            return Err(FlowerError::Decode("refusal presented as a page".into()));
        }
        wire.history.validate().map_err(FlowerError::Decode)?;
        let rows = decode_rows(wire.rows)?;
        Ok((
            rows,
            PageVersion {
                history: wire.history,
                revision: wire.revision,
            },
            wire.metadata,
        ))
    }
}

pub struct SqlPages<T> {
    client: FlowerClient,
    call: Arc<QueryRequest>,
    marker: PhantomData<fn() -> T>,
}

impl<T> Clone for SqlPages<T> {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            call: self.call.clone(),
            marker: PhantomData,
        }
    }
}

impl FlowerClient {
    pub fn sql_pages<T: DeserializeOwned + 'static>(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &impl Serialize,
    ) -> Result<SqlPages<T>, FlowerError> {
        // RawValue forbids objects beginning with a literal RawValue key.
        // Validate that the serializer produced exactly one JSON value.
        let args = serde_json::to_vec(args).map_err(|e| FlowerError::Decode(e.to_string()))?;
        serde_json::from_slice::<serde::de::IgnoredAny>(&args)
            .map_err(|e| FlowerError::Decode(e.to_string()))?;
        Ok(SqlPages {
            client: self.clone(),
            call: Arc::new(QueryRequest {
                db: db.to_string(),
                module: module.to_string(),
                name: name.to_string(),
                args,
                credentials: None,
            }),
            marker: PhantomData,
        })
    }
}

impl<T: DeserializeOwned + 'static> SqlPages<T> {
    /// Supply JSON guest credentials for this query's lifetime.
    pub fn with_credentials(mut self, credentials: Value) -> Self {
        Arc::make_mut(&mut self.call).credentials = Some(credentials);
        self
    }

    fn request(&self, fields: PageFields) -> Result<PageRequest, FlowerError> {
        fields
            .validate()
            .map_err(|msg| FlowerError::Unsupported(msg.into()))?;
        Ok(PageRequest {
            call: self.call.clone(),
            fields,
        })
    }

    fn numbered_request(&self, size: u32, number: u64) -> Result<PageRequest, FlowerError> {
        self.request(PageFields {
            mode: PageMode::Numbered,
            page_size: size,
            page: Some(number),
            cursor: None,
        })
    }

    async fn read<R>(
        &self,
        request: &PageRequest,
        read: &PageRead,
        decode: impl FnOnce(&[u8]) -> Result<R, FlowerError>,
    ) -> Result<R, FlowerError> {
        if read.options.at_least.is_some() {
            return Err(FlowerError::Unsupported(
                "SQL pages do not carry a causal log position".into(),
            ));
        }
        let call = Call {
            method: Method::Post,
            path: "/v1/page",
            body: &request.encode(None)?,
            db: Some(&self.call.db),
            headers: &[],
            credentials: read
                .options
                .credentials
                .as_ref()
                .or(self.client.credentials.as_ref()),
        };
        let check = || read.verify();
        let reply = self
            .client
            .send_request(&call, &read.options, Some(&check))
            .await;
        read.verify()?;
        let reply = reply?;
        if reply.status != 200 {
            return Err(FlowerError::Http(Box::new(
                flower_protocol::Problem::from_body(reply.status, &reply.body, None),
            )));
        }
        if reply.body.len() > MAX_PAGE_BYTES
            || reply.headers.iter().any(|(key, value)| {
                key.eq_ignore_ascii_case("x-flower-protocol-version") && value != "1"
            })
        {
            return Err(FlowerError::Decode("unsupported page response".into()));
        }
        let result = decode(&reply.body);
        // Deserializing T runs caller code, which may change accounts or cancel.
        read.verify()?;
        result
    }

    pub async fn numbered(
        &self,
        size: u32,
        number: u64,
        options: &RequestOptions,
    ) -> Result<NumberedPage<T>, FlowerError> {
        let request = self.numbered_request(size, number)?;
        self.read(&request, &PageRead::new(&self.client, options), |bytes| {
            let (rows, version, metadata) = WirePage::<WindowMetadata>::decode(bytes)?;
            let window = metadata.with_rows(rows);
            window.validate(size, number)?;
            Ok(NumberedPage { version, window })
        })
        .await
    }

    pub async fn after(
        &self,
        mode: CursorMode,
        size: u32,
        cursor: Option<&str>,
        options: &RequestOptions,
    ) -> Result<CursorPage<T>, FlowerError> {
        self.cursor(mode, size, cursor, &PageRead::new(&self.client, options))
            .await
    }

    async fn cursor(
        &self,
        mode: CursorMode,
        size: u32,
        cursor: Option<&str>,
        read: &PageRead,
    ) -> Result<CursorPage<T>, FlowerError> {
        #[derive(Deserialize)]
        struct Metadata {
            // The final response must explicitly contain a null cursor.
            #[serde(deserialize_with = "Option::deserialize")]
            cursor: Option<String>,
            done: bool,
        }
        if cursor.is_some_and(|s| s.len() > MAX_CURSOR_BYTES) {
            return Err(FlowerError::Unsupported("invalid cursor length".into()));
        }
        let request = self.request(PageFields {
            mode: match mode {
                CursorMode::Moving => PageMode::Moving,
                CursorMode::Export => PageMode::Export,
            },
            page_size: size,
            page: None,
            cursor: cursor.map(str::to_owned),
        })?;
        self.read(&request, read, |bytes| {
            let (rows, version, metadata) = WirePage::<Metadata>::decode(bytes)?;
            let Metadata { cursor: next, done } = metadata;
            if rows.len() > size as usize
                || done != next.is_none()
                || next
                    .as_ref()
                    .is_some_and(|s| s.is_empty() || s.len() > MAX_CURSOR_BYTES)
                || (!done && (rows.is_empty() || next.as_deref() == cursor))
            {
                return Err(FlowerError::Decode("inconsistent cursor page".into()));
            }
            Ok(CursorPage {
                rows,
                version,
                cursor: next,
                done,
            })
        })
        .await
    }

    pub fn watch(
        &self,
        size: u32,
        number: u64,
        mut options: WatchOptions,
    ) -> Result<PageWatch<T>, FlowerError> {
        self.numbered_request(size, number)?;
        let identity = PageIdentity::capture(
            options
                .credentials
                .as_ref()
                .or(self.client.credentials.as_ref()),
        );
        identity.freeze(&mut options.credentials);
        Ok(PageWatch {
            identity,
            query: self.clone(),
            size,
            target: number,
            options,
            stream: None,
            opening: None,
            last_progress: Instant::now(),
            seen: None,
            delay: Duration::ZERO,
            sync: true,
            closed: false,
        })
    }
}

#[derive(Debug)]
pub enum PageState<T> {
    Synchronizing,
    Live(NumberedPage<T>),
    Offline(FlowerError),
    Denied(FlowerError),
    Failed(FlowerError),
    Closed,
}

/// A pull-driven watch. Navigation requires exclusive access and drops the previous connection
/// and its patch baseline before the next poll. Dropping this handle cancels the subscription.
pub struct PageWatch<T> {
    identity: PageIdentity,
    query: SqlPages<T>,
    size: u32,
    target: u64,
    options: WatchOptions,
    stream: Option<DeltaStream>,
    opening: Option<BoxFuture<'static, Result<DeltaStream, FlowerError>>>,
    // Last received bytes on a connected stream, or the start of reconnect backoff.
    last_progress: Instant,
    seen: Option<PageVersion>,
    delay: Duration,
    sync: bool,
    closed: bool,
}

impl<T: DeserializeOwned + 'static> PageWatch<T> {
    pub fn go_to(&mut self, number: u64) -> Result<(), FlowerError> {
        self.query.numbered_request(self.size, number)?;
        self.target = number;
        self.opening = None;
        self.stream = None;
        self.delay = Duration::ZERO;
        self.sync = true;
        Ok(())
    }

    pub fn resize(&mut self, size: u32) -> Result<(), FlowerError> {
        check_size(size)?;
        self.size = size;
        self.go_to(1)
    }

    pub fn cancel(&mut self) {
        self.opening = None;
        self.stream = None;
        self.closed = true;
    }

    /// Wait for a state change. Losing a `select!` race preserves this connection attempt,
    /// its backoff and the deadline measured from the last received bytes. Navigation,
    /// cancellation or dropping the handle releases the request. An unavailable authority
    /// or a broken stream clears the live state before reconnecting.
    pub async fn next(&mut self) -> PageState<T> {
        if self.closed
            || self
                .options
                .cancel
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
        {
            self.cancel();
            return PageState::Closed;
        }
        if let Err(error) = self.identity.verify() {
            self.cancel();
            return PageState::Denied(error);
        }
        if self.sync {
            self.sync = false;
            return PageState::Synchronizing;
        }
        let reply = if let Some(cancel) = self.options.cancel.clone() {
            tokio::select! {
                biased;
                () = cancel.cancelled() => Err(FlowerError::Cancelled),
                item = self.read_window() => item,
            }
        } else {
            self.read_window().await
        };
        if let Err(error) = self.identity.verify() {
            self.cancel();
            return PageState::Denied(error);
        }
        if self
            .options
            .cancel
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            self.cancel();
            return PageState::Closed;
        }
        match reply {
            Ok(None) => PageState::Synchronizing,
            Ok(Some(page)) => {
                self.delay = Duration::ZERO;
                PageState::Live(page)
            }
            Err(error) => {
                self.stream = None;
                if error.is_auth()
                    || error
                        .problem()
                        .is_some_and(|p| p.status == 401 || p.status == 403)
                    || error.problem().is_some_and(|p| {
                        p.origin == flower_protocol::Origin::Host
                            && p.status == 503
                            && p.code == "watch_scope_changed"
                    })
                {
                    self.closed = true;
                    PageState::Denied(error)
                } else if !matches!(error, FlowerError::Business { .. }) && error.is_transient() {
                    self.last_progress = Instant::now();
                    self.delay =
                        (self.delay * 2).clamp(Duration::from_millis(250), Duration::from_secs(10));
                    if let Some(hint) = error.problem().and_then(|p| p.retry_after_ms) {
                        self.delay = self.delay.max(Duration::from_millis(hint));
                    }
                    PageState::Offline(error)
                } else {
                    self.closed = true;
                    if matches!(error, FlowerError::Cancelled) {
                        PageState::Closed
                    } else {
                        PageState::Failed(error)
                    }
                }
            }
        }
    }

    fn start_open(&mut self, gaps: u32) -> Result<(), FlowerError> {
        let call = self.query.numbered_request(self.size, self.target)?;
        let route = self.query.call.clone();
        let client = self.query.client.clone();
        let options = self.options.clone();
        self.opening = Some(Box::pin(async move {
            client
                .open_delta_stream(
                    &route.db,
                    &route.module,
                    &route.name,
                    Arc::new(WatchArgs::Page(call)),
                    &options,
                    gaps,
                )
                .await
        }));
        Ok(())
    }

    async fn read_window(&mut self) -> Result<Option<NumberedPage<T>>, FlowerError> {
        if self.stream.is_none() {
            if self.opening.is_none() {
                let left = self.delay.saturating_sub(self.last_progress.elapsed());
                if !left.is_zero() {
                    tokio::time::sleep(left).await;
                    self.identity.verify()?;
                }
                self.start_open(0)?;
            }
            // A select! caller can drop next() while waiting for headers. The handle
            // owns this request until completion, navigation, cancellation or drop.
            let result = self.opening.as_mut().expect("prepared above").await;
            self.opening = None;
            self.stream = Some(result?);
            self.last_progress = Instant::now();
        }
        let stream = self.stream.as_mut().expect("connected above");
        loop {
            let left = Duration::from_secs(45).saturating_sub(self.last_progress.elapsed());
            let frame = tokio::time::timeout(left, stream.next_frame())
                .await
                .map_err(|_| FlowerError::Timeout)?
                .ok_or_else(|| FlowerError::Transport("page watch disconnected".into()))?;
            let event = match frame {
                Frame::Event(event) => event,
                Frame::Resynchronizing(gaps) => {
                    self.stream = None;
                    self.start_open(gaps)?;
                    return Ok(None);
                }
                Frame::Activity => {
                    self.last_progress = Instant::now();
                    self.identity.verify()?;
                    continue;
                }
            };
            let (revision, value) = match event? {
                WatchEvent::Snapshot { revision, value }
                | WatchEvent::Reset { revision, value } => (revision, value),
            };
            let history = stream
                .history()
                .cloned()
                .ok_or_else(|| FlowerError::Decode("page watch omitted history".into()))?;
            history.validate().map_err(FlowerError::Decode)?;
            if self
                .seen
                .as_ref()
                .is_some_and(|v| v.history == history && revision < v.revision)
            {
                return Err(FlowerError::Transport(
                    "page revision moved backward".into(),
                ));
            }
            let Value::Object(mut fields) = value else {
                return Err(FlowerError::Decode("expected a page window".into()));
            };
            let rows = fields
                .remove("rows")
                .ok_or_else(|| FlowerError::Decode("missing page rows".into()))?;
            let metadata: WindowMetadata = decode_result(Value::Object(fields))?;
            let window = metadata.with_rows(decode_rows(rows)?);
            window.validate(self.size, self.target)?;
            let version = PageVersion { history, revision };
            self.seen = Some(version.clone());
            if window.page != self.target {
                self.target = window.page;
                self.stream = None;
            }
            return Ok(Some(NumberedPage { window, version }));
        }
    }
}

/// A sink stages one attempt at a time. Publish must make all staged rows visible atomically.
pub trait ExportSink<T> {
    type Error: From<FlowerError>;
    /// Start a new staging area or recover a checkpoint and truncate its unconfirmed suffix.
    fn begin(&mut self) -> Result<Option<String>, Self::Error>;
    /// Durably append this page and its continuation (if any).
    fn append(&mut self, page: &CursorPage<T>) -> Result<(), Self::Error>;
    /// Finish any blocking preparation before the SDK checks cancellation and ownership
    /// at the publication boundary. The destination must remain private at this stage.
    fn prepare_publish(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
    /// Atomically expose the prepared attempt.
    fn publish(&mut self) -> Result<(), Self::Error>;
    fn discard(&mut self) -> Result<(), Self::Error>;
}

impl<T: DeserializeOwned + 'static> SqlPages<T> {
    /// Reopen on expired or invalidated attempts, with bounded backoff and cancellation.
    /// A transient read failure leaves the last durable checkpoint available for process recovery.
    pub async fn export<S: ExportSink<T>>(
        &self,
        size: u32,
        max_attempts: u32,
        cancel: &CancellationToken,
        sink: &mut S,
    ) -> Result<PageVersion, S::Error> {
        check_size(size)?;
        if !(1..=100).contains(&max_attempts) {
            return Err(
                FlowerError::Unsupported("export attempt limit must be in 1..=100".into()).into(),
            );
        }
        let read = PageRead::new(
            &self.client,
            &RequestOptions::retrying().cancel(cancel.clone()),
        );
        let verify_owner = |sink: &mut S| -> Result<(), S::Error> {
            if let Err(error) = read.identity.verify() {
                sink.discard()?;
                return Err(error.into());
            }
            Ok(())
        };
        let publishable = |sink: &mut S| -> Result<(), S::Error> {
            verify_owner(sink)?;
            if cancel.is_cancelled() {
                return Err(FlowerError::Cancelled.into());
            }
            Ok(())
        };
        for attempt in 1..=max_attempts {
            read.identity.verify()?;
            if cancel.is_cancelled() {
                return Err(FlowerError::Cancelled.into());
            }
            let mut cursor = sink.begin()?;
            let mut opened: Option<PageVersion> = None;
            loop {
                verify_owner(sink)?;
                let result = self
                    .cursor(CursorMode::Export, size, cursor.as_deref(), &read)
                    .await;
                verify_owner(sink)?;
                match result {
                    Ok(page) => {
                        if cancel.is_cancelled() {
                            return Err(FlowerError::Cancelled.into());
                        }
                        if opened
                            .as_ref()
                            .is_some_and(|version| *version != page.version)
                        {
                            sink.discard()?;
                            return Err(FlowerError::Decode(
                                "export reference revision changed".into(),
                            )
                            .into());
                        }
                        opened.get_or_insert_with(|| page.version.clone());
                        sink.append(&page)?;
                        if page.done {
                            publishable(sink)?;
                            sink.prepare_publish()?;
                            publishable(sink)?;
                            sink.publish()?;
                            return Ok(page.version);
                        }
                        cursor = page.cursor;
                    }
                    Err(error)
                        if error.problem().is_some_and(|p| {
                            p.origin == flower_protocol::Origin::Host
                                && matches!(
                                    (p.status, p.code.as_str()),
                                    (409, "cursor_restart") | (410, "cursor_expired")
                                )
                        }) =>
                    {
                        sink.discard()?;
                        if attempt == max_attempts {
                            return Err(error.into());
                        }
                        break;
                    }
                    Err(error) => {
                        if !error.is_transient() && !matches!(error, FlowerError::Cancelled) {
                            sink.discard()?;
                        }
                        return Err(error.into());
                    }
                }
            }
            let delay = Duration::from_millis(100 << (attempt - 1).min(4));
            tokio::select! { biased; ()=cancel.cancelled()=>return Err(FlowerError::Cancelled.into()), ()=tokio::time::sleep(delay)=>{} }
        }
        unreachable!("bounded attempts return their final outcome")
    }
}
