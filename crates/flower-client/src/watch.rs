//! Watches: server-sent query snapshots with reconnecting
//! subscriptions.
//!
//! Pull-driven throughout: each `next` call drives the connection and
//! stall detection runs while polled. Dropping a watch releases its
//! connection. Reconnect begins with a fresh snapshot marked
//! `reset = true`; intermediate commits may be coalesced. This is not
//! an event-history cursor.
//!
//! Connections ask for deltas: after the first snapshot the server may
//! send a change as an RFC 6902 patch to the value it last sent, named
//! by that value's `id`. [`DeltaStream`] keeps the current value,
//! applies each patch and yields whole values, so every layer above
//! sees snapshots only. A patch that names another base, or does not
//! apply, is a gap: the stream reconnects at once for a fresh snapshot
//! and yields it as [`WatchEvent::Reset`]. After [`MAX_GAPS`] gaps in a
//! row it stops asking for deltas.

use std::collections::VecDeque;
use std::marker::PhantomData;
use std::pin::Pin;
use std::time::Duration;

use serde::de::DeserializeOwned;

use crate::client::{FlowerClient, QueryResult, before_timeout, decode_result, open_stream};
use crate::error::FlowerError;
use crate::retry::{Retry, reconnect_delay};
use crate::transport::{ByteStream, Credentials, Refusal, StreamResponse, next_chunk};

/// Default bytes buffered per SSE event (field lines plus data).
/// See [`crate::client::Builder::max_watch_event_bytes`].
pub const DEFAULT_MAX_WATCH_EVENT_BYTES: usize = 16 * 1024 * 1024;
/// Consecutive gaps after which a stream stops asking for deltas.
pub const MAX_GAPS: u32 = 3;

/// Raw watch options: credential override and connect timeout.
#[derive(Clone, Debug, Default)]
pub struct WatchOptions {
    /// Credential override.
    pub credentials: Option<Credentials>,
    /// Connect timeout override.
    pub timeout: Option<Duration>,
    pub cancel: Option<crate::CancellationToken>,
}

/// Subscription options: reconnect backoff, reconnect bound, stall
/// timeout and monotonic suppression.
#[derive(Clone, Debug)]
pub struct SubscribeOptions {
    /// Raw watch options.
    pub watch: WatchOptions,
    /// Reconnect backoff shape. `Off` connects once.
    pub retry: Retry,
    /// Maximum consecutive reconnects without a delivered event;
    /// `None` reconnects forever. A connection that delivers an
    /// event restarts the budget and the backoff. Defaults to `None`.
    pub max_reconnects: Option<u32>,
    /// Reconnect when no bytes (events, heartbeats or comments)
    /// arrive within this long. Dropping a pending `next()` leaves the
    /// timer running. If it expires before the next poll, the subscription
    /// discards that connection and any buffered bytes. Defaults to 45 s.
    pub stall_timeout: Duration,
    /// Suppress revisions older than the newest seen. Equal revisions
    /// still deliver. Defaults to false.
    pub monotonic: bool,
}

impl Default for SubscribeOptions {
    fn default() -> Self {
        SubscribeOptions {
            watch: WatchOptions::default(),
            retry: Retry::Default,
            max_reconnects: None,
            stall_timeout: Duration::from_secs(45),
            monotonic: false,
        }
    }
}

/// A raw watch event: a full snapshot, or a protocol reset carrying
/// the current value.
#[derive(Clone, Debug)]
pub enum WatchEvent {
    /// Full value at a revision.
    Snapshot {
        /// Database revision at evaluation.
        revision: u64,
        /// Evaluated value.
        value: serde_json::Value,
    },
    /// Resync marker with the current value.
    Reset {
        /// Database revision at evaluation.
        revision: u64,
        /// Evaluated value.
        value: serde_json::Value,
    },
}

/// A subscription update: decoded value at a revision. `reset` marks
/// the first event after (re)connecting.
#[derive(Clone, Debug)]
pub struct Update<T> {
    /// Database revision at evaluation.
    pub revision: u64,
    /// Decoded value.
    pub value: T,
    /// First event after (re)connecting.
    pub reset: bool,
    pub history: Option<flower_protocol::WatchHistory>,
    pub read_token: Option<flower_protocol::ReadToken>,
}

fn watch_token(
    database: &str,
    history: &flower_protocol::WatchHistory,
    revision: u64,
) -> Option<flower_protocol::ReadToken> {
    let token = flower_protocol::ReadToken {
        version: flower_protocol::VERSION,
        database: database.into(),
        group: history.group.clone(),
        incarnation: history.incarnation,
        revision: flower_protocol::Revision(revision),
        position: flower_protocol::LogPosition(0),
    };
    token.validate_header().ok()?;
    Some(token)
}

/// Whether a failure may clear on reconnect.
fn transient(error: &FlowerError) -> bool {
    error.is_transient()
}

/// The watch request: the query's call fields, asking for deltas when
/// `deltas`.
fn watch_body(
    db: &str,
    module: &str,
    name: &str,
    args: &serde_json::Value,
    deltas: bool,
) -> Result<Vec<u8>, FlowerError> {
    serde_json::to_vec(&flower_protocol::request::WatchRequest {
        call: flower_protocol::request::QueryRequest::new(db, module, name, args.clone()),
        deltas,
    })
    .map_err(|error| FlowerError::Decode(error.to_string()))
}

/// Incremental parser for the WHATWG `text/event-stream` format.
///
/// Lines end in CRLF, LF or a lone CR, including a CRLF split across
/// chunks. A blank line dispatches the buffered event; lines starting
/// with `:` are comments; `field: value` drops one leading space from
/// the value; a line without a colon is a field with an empty value.
/// `event` names the type, `data` lines join with LF, and other
/// fields are ignored. Blocks without data (heartbeats, comments) and
/// unknown event types dispatch nothing. Buffered bytes per event are
/// bounded: an event past the bound is discarded through its
/// terminating blank line and surfaces one decode error. An event the
/// stream ends before terminating is discarded.
///
/// [`Wire`]: one dispatched `snapshot`, `reset` or `patch` event.
struct SseParser {
    /// Maximum buffered bytes per event.
    limit: usize,
    /// The current line, without its terminator.
    line: Vec<u8>,
    /// Only the first line can start with the stream's UTF-8 byte order mark.
    first_line: bool,
    /// Whether the current line had any bytes, buffered or not.
    line_seen: bool,
    /// The previous line ended in CR: a leading LF completes CRLF.
    after_cr: bool,
    /// The event type buffer.
    kind: Vec<u8>,
    /// The data buffer, each line followed by LF.
    data: Vec<u8>,
    /// The current event overflowed the bound and is being discarded.
    oversized: bool,
    /// Dispatched events awaiting delivery.
    ready: VecDeque<Result<Wire, FlowerError>>,
}

/// One event as the server sent it.
#[derive(Clone, Debug, PartialEq)]
enum Wire {
    /// A whole value: `snapshot`, or `reset` with `reset` set.
    Value {
        reset: bool,
        revision: u64,
        history: Option<flower_protocol::WatchHistory>,
        /// Its identity, for patches; servers without deltas send none.
        id: Option<u64>,
        value: serde_json::Value,
    },
    /// A change to the value identified by `base`.
    Patch {
        revision: u64,
        id: u64,
        base: u64,
        /// RFC 6902 operations.
        operations: Vec<serde_json::Value>,
    },
}

impl SseParser {
    /// A parser bounding each event at `limit` bytes.
    fn new(limit: usize) -> Self {
        SseParser {
            limit,
            line: Vec::new(),
            first_line: true,
            line_seen: false,
            after_cr: false,
            kind: Vec::new(),
            data: Vec::new(),
            oversized: false,
            ready: VecDeque::new(),
        }
    }

    /// Feed a chunk, dispatching every event it completes.
    fn push(&mut self, mut chunk: &[u8]) {
        while let Some((&first, rest)) = chunk.split_first() {
            if std::mem::take(&mut self.after_cr) && first == b'\n' {
                chunk = rest;
                continue;
            }
            match chunk.iter().position(|byte| matches!(byte, b'\n' | b'\r')) {
                None => {
                    self.buffer_line(chunk);
                    return;
                }
                Some(end) => {
                    self.buffer_line(&chunk[..end]);
                    self.after_cr = chunk[end] == b'\r';
                    chunk = &chunk[end + 1..];
                    self.end_line();
                }
            }
        }
    }

    /// Pop the next dispatched event, if any.
    fn pop(&mut self) -> Option<Result<Wire, FlowerError>> {
        self.ready.pop_front()
    }

    /// Bytes currently buffered for the event in progress.
    fn buffered(&self) -> usize {
        self.line.len() + self.kind.len() + self.data.len()
    }

    /// Append bytes to the current line within the bound.
    fn buffer_line(&mut self, bytes: &[u8]) {
        if bytes.is_empty() {
            return;
        }
        self.line_seen = true;
        if self.oversized {
            return;
        }
        if self.buffered() + bytes.len() > self.limit {
            self.overflow();
            return;
        }
        self.line.extend_from_slice(bytes);
    }

    /// Drop the event in progress; it surfaces as an error at its
    /// terminating blank line.
    fn overflow(&mut self) {
        self.oversized = true;
        self.line = Vec::new();
        self.kind = Vec::new();
        self.data = Vec::new();
    }

    /// Process one complete line.
    fn end_line(&mut self) {
        let line = std::mem::take(&mut self.line);
        let line = if std::mem::take(&mut self.first_line) {
            line.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&line)
        } else {
            &line[..]
        };
        if !std::mem::take(&mut self.line_seen) {
            self.dispatch();
            return;
        }
        if self.oversized || line.first() == Some(&b':') {
            return;
        }
        let (field, value) = match line.iter().position(|byte| *byte == b':') {
            Some(colon) => {
                let value = &line[colon + 1..];
                (&line[..colon], value.strip_prefix(b" ").unwrap_or(value))
            }
            None => (line, &[][..]),
        };
        match field {
            b"event" => self.kind = value.to_vec(),
            b"data" => {
                self.data.extend_from_slice(value);
                self.data.push(b'\n');
                if self.buffered() > self.limit {
                    self.overflow();
                }
            }
            // `id`, `retry` and unknown fields carry nothing here.
            _ => {}
        }
    }

    /// Dispatch the buffered event at a blank line.
    fn dispatch(&mut self) {
        let kind = std::mem::take(&mut self.kind);
        let mut data = std::mem::take(&mut self.data);
        if std::mem::take(&mut self.oversized) {
            self.ready.push_back(Err(FlowerError::Decode(format!(
                "watch event exceeds {} bytes",
                self.limit
            ))));
            return;
        }
        if data.is_empty() {
            return;
        }
        data.pop();
        let event = match kind.as_slice() {
            b"error" => Err(stream_error(&data)),
            b"snapshot" => decode_value(&data, false),
            b"reset" => decode_value(&data, true),
            b"patch" => decode_patch(&data),
            // Unknown events are forward-compatible noise.
            _ => return,
        };
        self.ready.push_back(event);
    }
}

fn stream_error(data: &[u8]) -> FlowerError {
    let mut json = match flower_protocol::json::parse_wire_json(data) {
        Ok(serde_json::Value::Object(fields)) => serde_json::Value::Object(fields),
        _ => return FlowerError::Decode("invalid watch error envelope".into()),
    };
    let status = json["problem"]["status"]
        .as_u64()
        .and_then(|n| u16::try_from(n).ok())
        .filter(|status| (100..=999).contains(status))
        .unwrap_or(500);
    // SSE's event name already identifies an error; its body omits unary's ok discriminator.
    json["ok"] = serde_json::Value::Bool(false);
    FlowerError::Http(Box::new(flower_protocol::Problem::from_body(
        status,
        &serde_json::to_vec(&json).expect("JSON value serializes"),
        None,
    )))
}

/// Parse an event's JSON payload object.
fn payload(data: &[u8]) -> Result<serde_json::Map<String, serde_json::Value>, FlowerError> {
    match flower_protocol::json::parse_wire_json(data) {
        Ok(serde_json::Value::Object(fields)) => Ok(fields),
        Ok(_) => Err(FlowerError::Decode(
            "watch event is not an object".to_string(),
        )),
        Err(error) => Err(FlowerError::Decode(format!("watch event: {error}"))),
    }
}

/// A required unsigned field of an event payload.
fn number(
    fields: &serde_json::Map<String, serde_json::Value>,
    name: &str,
) -> Result<u64, FlowerError> {
    fields
        .get(name)
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| FlowerError::Decode(format!("watch event has no {name}")))
}

/// Decode a `snapshot` or `reset` event's JSON data.
fn decode_value(data: &[u8], reset: bool) -> Result<Wire, FlowerError> {
    let mut fields = payload(data)?;
    let history = fields
        .remove("history")
        .filter(|value| !value.is_null())
        .map(serde_json::from_value::<flower_protocol::WatchHistory>)
        .transpose()
        .map_err(|error| FlowerError::Decode(error.to_string()))?;
    if let Some(history) = &history {
        history.validate().map_err(FlowerError::Decode)?;
    }
    let value = fields
        .remove("value")
        .ok_or_else(|| FlowerError::Decode("watch event has no value".to_string()))?;
    if !flower_protocol::json::fits_depth(&value, 0) {
        return Err(FlowerError::Decode(
            "watch value exceeds depth bound".into(),
        ));
    }
    Ok(Wire::Value {
        reset,
        history,
        revision: number(&fields, "revision")?,
        id: fields.get("id").and_then(serde_json::Value::as_u64),
        value,
    })
}

/// Decode a `patch` event's JSON data.
fn decode_patch(data: &[u8]) -> Result<Wire, FlowerError> {
    let mut fields = payload(data)?;
    let operations = match fields.remove("patch") {
        Some(serde_json::Value::Array(operations)) => operations,
        _ => {
            return Err(FlowerError::Decode(
                "watch patch has no operations".to_string(),
            ));
        }
    };
    Ok(Wire::Patch {
        revision: number(&fields, "revision")?,
        id: number(&fields, "id")?,
        base: number(&fields, "base")?,
        operations,
    })
}

/// Apply RFC 6902 `add`, `remove` and `replace` operations in order.
/// A failure leaves `value` partly patched; callers resync.
fn apply_patch(
    value: &mut serde_json::Value,
    operations: &[serde_json::Value],
) -> Result<(), String> {
    for operation in operations {
        let op = operation
            .get("op")
            .and_then(serde_json::Value::as_str)
            .ok_or("operation has no op")?;
        let path = operation
            .get("path")
            .and_then(serde_json::Value::as_str)
            .ok_or("operation has no path")?;
        let replacement = operation.get("value").filter(|_| op != "remove");
        if !matches!(op, "add" | "remove" | "replace") {
            return Err(format!("unsupported operation `{op}`"));
        }
        if op != "remove" && replacement.is_none() {
            return Err(format!("`{op}` has no value"));
        }
        // A replacement counts the containers at its destination. Escaped
        // slashes in a JSON Pointer segment are written as "~1".
        if let Some(replacement) = replacement
            && !flower_protocol::json::fits_depth(replacement, path.matches('/').count())
        {
            return Err("watch patch exceeds depth bound".into());
        }
        if path.is_empty() {
            *value = replacement.ok_or("cannot remove the whole value")?.clone();
            continue;
        }
        let (parent, last) = path
            .rsplit_once('/')
            .ok_or_else(|| format!("bad pointer `{path}`"))?;
        let key = last.replace("~1", "/").replace("~0", "~");
        let target = value
            .pointer_mut(parent)
            .ok_or_else(|| format!("no parent at `{path}`"))?;
        match target {
            serde_json::Value::Object(fields) => match (op, replacement) {
                ("add", Some(replacement)) => {
                    fields.insert(key, replacement.clone());
                }
                ("replace", Some(replacement)) => match fields.get_mut(&key) {
                    Some(slot) => *slot = replacement.clone(),
                    None => return Err(format!("nothing to replace at `{path}`")),
                },
                _ => {
                    if fields.remove(&key).is_none() {
                        return Err(format!("nothing to remove at `{path}`"));
                    }
                }
            },
            serde_json::Value::Array(items) => {
                let index = if op == "add" && key == "-" {
                    items.len()
                } else {
                    key.parse::<usize>()
                        .map_err(|_| format!("bad array index at `{path}`"))?
                };
                match (op, replacement) {
                    ("add", Some(replacement)) if index <= items.len() => {
                        items.insert(index, replacement.clone());
                    }
                    ("replace", Some(replacement)) if index < items.len() => {
                        items[index] = replacement.clone();
                    }
                    ("remove", _) if index < items.len() => {
                        items.remove(index);
                    }
                    _ => return Err(format!("index out of range at `{path}`")),
                }
            }
            _ => return Err(format!("`{path}` names inside a scalar")),
        }
    }
    Ok(())
}

/// One step of a watch connection.
pub(crate) enum Frame {
    Resynchronizing(u32),
    /// A dispatched event, or a decode or transport failure.
    Event(Result<WatchEvent, FlowerError>),
    /// Bytes arrived without completing an event: heartbeats,
    /// comments or part of an event. Proof the connection lives.
    Activity,
}

/// A caller can drop next() while waiting for headers. Keep the HTTP
/// attempt and its original timeout across polls, including during resync.
struct Connecting {
    started: tokio::time::Instant,
    headers: futures_util::future::BoxFuture<'static, Result<StreamResponse, FlowerError>>,
}

use std::sync::Arc;
pub(crate) enum WatchArgs {
    Json(serde_json::Value),
    Page(crate::pagination::PageRequest),
}
struct Reopen {
    client: FlowerClient,
    db: String,
    module: String,
    name: String,
    args: Arc<WatchArgs>,
    options: WatchOptions,
    connecting: Option<Connecting>,
    // A dropped poll releases a refusal body but must keep the status and delay.
    interrupted: Option<Refusal>,
}

impl Reopen {
    fn new(
        client: &FlowerClient,
        db: &str,
        module: &str,
        name: &str,
        args: Arc<WatchArgs>,
        options: &WatchOptions,
    ) -> Self {
        Self {
            client: client.clone(),
            db: db.to_string(),
            module: module.to_string(),
            name: name.to_string(),
            args,
            options: options.clone(),
            connecting: None,
            interrupted: None,
        }
    }

    async fn open(&mut self, deltas: bool) -> Result<ByteStream, FlowerError> {
        let timeout = self.options.timeout.unwrap_or(self.client.timeout);
        let remaining = self.connecting.as_ref().map_or(timeout, |request| {
            timeout.saturating_sub(request.started.elapsed())
        });
        let headers = async {
            if self.connecting.is_none() {
                let (path, body) = match &*self.args {
                    WatchArgs::Json(value) => (
                        "/v1/watch",
                        watch_body(&self.db, &self.module, &self.name, value, deltas)?,
                    ),
                    WatchArgs::Page(page) => ("/v1/watch-page", page.encode(Some(deltas))?),
                };
                let transport = self.client.transport.clone();
                let credentials = self
                    .options
                    .credentials
                    .as_ref()
                    .or(self.client.credentials.as_ref())
                    .cloned();
                self.connecting = Some(Connecting {
                    started: tokio::time::Instant::now(),
                    headers: Box::pin(async move {
                        transport
                            .post_stream(path, &body, credentials.as_ref())
                            .await
                    }),
                });
            }
            let request = self.connecting.as_mut().expect("pending watch request");
            let result = (&mut request.headers).await;
            self.connecting = None;
            result
        };
        let request = open_stream(
            headers,
            remaining,
            Some(self.client.max_watch_event_bytes),
            &mut self.interrupted,
        );
        let result = if let Some(cancel) = &self.options.cancel {
            tokio::select! {
                biased;
                () = cancel.cancelled() => Err(FlowerError::Cancelled),
                response = request => response,
            }
        } else {
            request.await
        };
        self.connecting = None;
        result
    }
}

enum Connection {
    Open(ByteStream),
    Resync,
    Finished,
}

/// A raw watch: one logical watch yielding whole values. Patches apply
/// to the value it holds; a gap reopens the connection once for a fresh
/// snapshot, yielded as [`WatchEvent::Reset`].
pub struct DeltaStream {
    connection: Connection,
    parser: SseParser,
    /// History of the last delivered value. A chunk can buffer several
    /// snapshots and patches, each belonging to its own base.
    history: Option<flower_protocol::WatchHistory>,
    /// The value the stream holds and the identity the server gave it.
    current: Option<(Option<u64>, serde_json::Value)>,
    /// How to reconnect after a gap; `None` cannot.
    reopen: Option<Reopen>,
    /// Whether the connection asks for deltas.
    deltas: bool,
    /// Gaps since a patch last applied.
    gaps: u32,
    /// The next whole value follows a resync.
    resynced: bool,
}

impl std::fmt::Debug for DeltaStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DeltaStream")
            .field("buffered", &self.parser.buffered())
            .field("finished", &matches!(self.connection, Connection::Finished))
            .field("deltas", &self.deltas)
            .field("gaps", &self.gaps)
            .finish()
    }
}

impl DeltaStream {
    /// Parse a connected body stream.
    fn new(stream: ByteStream, reopen: Option<Reopen>, deltas: bool) -> Self {
        let limit = reopen
            .as_ref()
            .map_or(DEFAULT_MAX_WATCH_EVENT_BYTES, |source| {
                source.client.max_watch_event_bytes
            });
        DeltaStream {
            connection: Connection::Open(stream),
            parser: SseParser::new(limit),
            history: None,
            current: None,
            reopen,
            deltas,
            gaps: 0,
            resynced: false,
        }
    }

    fn disconnect(&mut self, next: Connection) {
        self.connection = next;
        self.current = None;
        self.history = None;
        self.parser = SseParser::new(self.parser.limit);
    }

    fn finish(&mut self) {
        self.reopen = None;
        self.disconnect(Connection::Finished);
    }

    /// Poll the next event: `None` is a clean EOF.
    pub async fn next_event(&mut self) -> Option<Result<WatchEvent, FlowerError>> {
        loop {
            if matches!(self.connection, Connection::Finished) {
                return None;
            }
            let cancel = self.reopen.as_ref().and_then(|r| r.options.cancel.clone());
            let next = if let Some(cancel) = cancel {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => {
                        self.finish();
                        return Some(Err(FlowerError::Cancelled));
                    }
                    next = self.next_frame() => next,
                }
            } else {
                self.next_frame().await
            };
            if let Frame::Event(event) = next? {
                return Some(event);
            }
        }
    }

    /// Poll one step: a buffered event, else the next chunk read.
    /// Cancel-safe while reading and reconnecting. Record the gap before
    /// awaiting a new stream so a dropped poll cannot reuse the old one.
    pub(crate) fn history(&self) -> Option<&flower_protocol::WatchHistory> {
        self.history.as_ref()
    }
    pub(crate) async fn next_frame(&mut self) -> Option<Frame> {
        if let Some(wire) = self.parser.pop() {
            // After repeated gaps we explicitly request snapshots only.
            // Another patch would otherwise reopen the same broken stream forever.
            if !self.deltas && matches!(wire, Ok(Wire::Patch { .. })) {
                self.finish();
                return Some(Frame::Event(Err(FlowerError::Decode(
                    "unexpected patch on a snapshot-only watch".into(),
                ))));
            }
            return match self.absorb(wire) {
                Ok(event) => Some(Frame::Event(Ok(event))),
                Err(Gap::Event(error)) => {
                    if !matches!(error, FlowerError::Decode(_)) {
                        self.finish();
                    }
                    Some(Frame::Event(Err(error)))
                }
                Err(Gap::Resync(_))
                    if self
                        .reopen
                        .as_ref()
                        .is_some_and(|r| matches!(&*r.args, WatchArgs::Page(_))) =>
                {
                    Some(Frame::Resynchronizing(self.gaps.saturating_add(1)))
                }
                Err(Gap::Resync(reason)) => {
                    if self.reopen.is_none() {
                        self.finish();
                        return Some(Frame::Event(Err(FlowerError::Decode(format!(
                            "{reason}; reconnect to resync"
                        )))));
                    }
                    self.gaps += 1;
                    self.disconnect(Connection::Resync);
                    Some(Frame::Activity)
                }
            };
        }
        let stream = match &mut self.connection {
            Connection::Finished => return None,
            Connection::Resync => {
                return Some(match self.resync().await {
                    Ok(()) => Frame::Activity,
                    Err(error) => {
                        self.finish();
                        Frame::Event(Err(error))
                    }
                });
            }
            Connection::Open(stream) => stream,
        };
        match next_chunk(stream).await {
            None => {
                self.finish();
                None
            }
            Some(Err(error)) => {
                self.finish();
                Some(Frame::Event(Err(error)))
            }
            Some(Ok(chunk)) => {
                self.parser.push(&chunk);
                Some(Frame::Activity)
            }
        }
    }

    /// Turn one wire event into a whole value: values replace what the
    /// stream holds, patches apply to it.
    fn absorb(&mut self, wire: Result<Wire, FlowerError>) -> Result<WatchEvent, Gap> {
        match wire {
            // A decode failure loses an event, which may be a value the
            // next patch builds on: forget the value so that patch resyncs.
            Err(error) => {
                self.current = None;
                Err(Gap::Event(error))
            }
            Ok(Wire::Value {
                reset,
                revision,
                history,
                id,
                value,
            }) => {
                self.history = history;
                self.current = Some((id, value.clone()));
                let reset = std::mem::take(&mut self.resynced) || reset;
                Ok(if reset {
                    WatchEvent::Reset { revision, value }
                } else {
                    WatchEvent::Snapshot { revision, value }
                })
            }
            Ok(Wire::Patch {
                revision,
                id,
                base,
                operations,
            }) => {
                let Some((Some(held), value)) = self.current.as_mut() else {
                    self.current = None;
                    return Err(Gap::Resync(format!(
                        "watch patch {id} names base {base}, but no identified value is held"
                    )));
                };
                if *held != base {
                    let reason = format!("watch patch {id} names base {base}, but {held} is held");
                    self.current = None;
                    return Err(Gap::Resync(reason));
                }
                if let Err(error) = apply_patch(value, &operations) {
                    self.current = None;
                    return Err(Gap::Resync(format!(
                        "watch patch {id} does not apply: {error}"
                    )));
                }
                *held = id;
                self.gaps = 0;
                Ok(WatchEvent::Snapshot {
                    revision,
                    value: value.clone(),
                })
            }
        }
    }

    /// Reconnect for a fresh snapshot after a gap, without deltas once
    /// [`MAX_GAPS`] gaps came in a row.
    async fn resync(&mut self) -> Result<(), FlowerError> {
        let reopen = self
            .reopen
            .as_mut()
            .expect("resync requires a watch request");
        let deltas = self.deltas && self.gaps < MAX_GAPS;
        let stream = reopen.open(deltas).await?;
        self.connection = Connection::Open(stream);
        self.deltas = deltas;
        self.resynced = true;
        Ok(())
    }
}

/// Why an event could not become a value.
enum Gap {
    /// A failed event, surfaced as is.
    Event(FlowerError),
    /// The stream lost track of the value: resync.
    Resync(String),
}

/// A typed watch: one connection yielding decoded values.
pub struct ValueWatch<T> {
    deltas: DeltaStream,
    marker: PhantomData<T>,
}

impl<T: DeserializeOwned + 'static> ValueWatch<T> {
    /// Poll the next decoded value: `None` is a clean EOF.
    pub async fn next(&mut self) -> Option<Result<QueryResult<T>, FlowerError>> {
        match self.deltas.next_event().await? {
            Ok(WatchEvent::Snapshot { value, revision })
            | Ok(WatchEvent::Reset { value, revision }) => {
                Some(decode_result(value).map(|value| QueryResult {
                    value,
                    staleness: Some(crate::Staleness::Unknown),
                    read_token: self.deltas.history.as_ref().and_then(|history| {
                        self.deltas
                            .reopen
                            .as_ref()
                            .and_then(|reopen| watch_token(&reopen.db, history, revision))
                    }),
                }))
            }
            Err(error) => Some(Err(error)),
        }
    }
}

/// A reconnecting typed subscription.
pub struct Subscription<T> {
    request: Reopen,
    options: SubscribeOptions,
    deltas: Option<DeltaStream>,
    max_revision: Option<u64>,
    history: Option<flower_protocol::WatchHistory>,
    fresh: bool,
    reconnects: u32,
    backoff: Option<Pin<Box<tokio::time::Sleep>>>,
    waiting_since: Option<tokio::time::Instant>,
    done: bool,
    marker: PhantomData<T>,
}

impl<T: DeserializeOwned + 'static> Subscription<T> {
    /// Adapt the pull API to a standard futures stream. Dropping it releases its connection.
    pub fn into_stream(self) -> impl futures_util::Stream<Item = Result<Update<T>, FlowerError>> {
        futures_util::stream::unfold(self, |mut subscription| async move {
            subscription.next().await.map(|item| (item, subscription))
        })
    }
    /// Poll the next update: `None` ends the subscription after its
    /// reconnect budget or a deterministic failure.
    pub async fn next(&mut self) -> Option<Result<Update<T>, FlowerError>> {
        loop {
            if self.done {
                return None;
            }
            if self
                .options
                .watch
                .cancel
                .as_ref()
                .is_some_and(crate::CancellationToken::is_cancelled)
            {
                self.done = true;
                self.deltas = None;
                self.request.connecting = None;
                self.backoff = None;
                return Some(Err(FlowerError::Cancelled));
            }
            // Keep the timer across dropped next() futures. A select!
            // loop must not shorten or restart the peer's Retry-After.
            if let Some(wait) = &mut self.backoff {
                if let Some(cancel) = &self.options.watch.cancel {
                    tokio::select! {
                        biased;
                        () = cancel.cancelled() => continue,
                        () = wait => {}
                    }
                } else {
                    wait.await;
                }
                self.backoff = None;
            }
            if self.deltas.is_none() {
                match self.connect().await {
                    Ok(deltas) => {
                        self.deltas = Some(deltas);
                        self.fresh = true;
                    }
                    Err(error) if transient(&error) => {
                        if !self.spend_reconnect() {
                            self.done = true;
                            return Some(Err(FlowerError::RetryFailed {
                                execution: error.execution(),
                                last: Box::new(error),
                                attempts: self.reconnects,
                                reason: crate::error::RetryStop::Attempts,
                            }));
                        }
                        self.schedule_backoff(error.problem().and_then(|p| p.retry_after_ms));
                        continue;
                    }
                    Err(error) => {
                        self.done = true;
                        return Some(Err(error));
                    }
                }
            }
            let deltas = self.deltas.as_mut().expect("connected above");
            // The stall timer restarts on every frame: any bytes,
            // heartbeat comments included, prove the connection lives.
            let frame = {
                let next = async {
                    if matches!(deltas.connection, Connection::Resync) {
                        // Opening a replacement stream has its own connect
                        // timeout, just like the initial connection.
                        Ok(deltas.next_frame().await)
                    } else {
                        // Dropping next() in a select! loop is not stream activity.
                        let left = if let Some(start) = self.waiting_since {
                            self.options.stall_timeout.saturating_sub(start.elapsed())
                        } else {
                            self.waiting_since = Some(tokio::time::Instant::now());
                            self.options.stall_timeout
                        };
                        before_timeout(left, deltas.next_frame()).await
                    }
                };
                if let Some(cancel) = &self.options.watch.cancel {
                    tokio::select! {biased;()=cancel.cancelled()=>{self.done=true;self.deltas=None;return Some(Err(FlowerError::Cancelled));},frame=next=>frame}
                } else {
                    next.await
                }
            };
            self.waiting_since = None;
            let frame = match frame {
                Ok(frame) => frame,
                Err(error) => {
                    self.deltas = None;
                    if !self.spend_reconnect() {
                        self.done = true;
                        return Some(Err(FlowerError::RetryFailed {
                            last: Box::new(error),
                            attempts: self.reconnects,
                            reason: crate::error::RetryStop::Attempts,
                            execution: flower_protocol::Execution::Unknown,
                        }));
                    }
                    self.schedule_backoff(None);
                    continue;
                }
            };
            let event = match frame {
                Some(Frame::Activity | Frame::Resynchronizing(_)) => continue,
                None => {
                    // Recover immediately after a previously live stream
                    // closes. Back off if it ended before a usable snapshot.
                    self.deltas = None;
                    if !self.spend_reconnect() {
                        self.done = true;
                        return None;
                    }
                    if self.fresh {
                        self.schedule_backoff(None);
                    }
                    continue;
                }
                Some(Frame::Event(Err(error))) if transient(&error) => {
                    self.deltas = None;
                    if !self.spend_reconnect() {
                        self.done = true;
                        return Some(Err(FlowerError::RetryFailed {
                            execution: error.execution(),
                            last: Box::new(error),
                            attempts: self.reconnects,
                            reason: crate::error::RetryStop::Attempts,
                        }));
                    }
                    self.schedule_backoff(error.problem().and_then(|p| p.retry_after_ms));
                    continue;
                }
                // A corrupt frame can be skipped on a live connection. A
                // rejected replacement stream has no next frame to read.
                Some(Frame::Event(Err(error))) => {
                    if !matches!(error, FlowerError::Decode(_))
                        || matches!(deltas.connection, Connection::Finished)
                    {
                        self.done = true;
                    }
                    return Some(Err(error));
                }
                Some(Frame::Event(Ok(event))) => event,
            };
            let (revision, value, reset) = match event {
                WatchEvent::Snapshot { revision, value } => (revision, value, false),
                WatchEvent::Reset { revision, value } => (revision, value, true),
            };
            let history = self.deltas.as_ref().and_then(|d| d.history.clone());
            let changed = self.history != history;
            // DeltaStream can reconnect after a patch gap without going
            // through connect(). Its reset also starts a new comparison
            // when neither side identified the history.
            self.fresh |= reset || changed;
            // Compare against the last delivered value. A frame that
            // fails to decode can neither advance nor erase that bound.
            let comparable = !changed && (history.is_some() || !self.fresh);
            if self.options.monotonic
                && comparable
                && self.max_revision.is_some_and(|max| revision < max)
            {
                continue;
            }
            return Some(decode_result(value).map(|value| {
                self.history = history.clone();
                self.max_revision = Some(revision);
                self.reconnects = 0;
                Update {
                    revision,
                    value,
                    reset: std::mem::take(&mut self.fresh),
                    read_token: history
                        .as_ref()
                        .and_then(|history| watch_token(&self.request.db, history, revision)),
                    history,
                }
            }));
        }
    }

    /// Open one watch connection.
    async fn connect(&mut self) -> Result<DeltaStream, FlowerError> {
        let stream = self.request.open(true).await?;
        let request = &self.request;
        let reopen = Reopen::new(
            &request.client,
            &request.db,
            &request.module,
            &request.name,
            request.args.clone(),
            &request.options,
        );
        Ok(DeltaStream::new(stream, Some(reopen), true))
    }

    /// Spend one reconnect, if budgeted.
    fn spend_reconnect(&mut self) -> bool {
        if matches!(self.options.retry, Retry::Off) {
            return false;
        }
        if self
            .options
            .max_reconnects
            .is_some_and(|max| self.reconnects >= max)
        {
            return false;
        }
        self.reconnects += 1;
        true
    }

    fn schedule_backoff(&mut self, hint: Option<u64>) {
        let policy = self.options.retry.policy().unwrap_or_default();
        let delay = reconnect_delay(&policy, self.reconnects.saturating_sub(1), hint);
        self.backoff = (!delay.is_zero()).then(|| Box::pin(tokio::time::sleep(delay)));
    }
}

impl FlowerClient {
    /// Open one raw watch: yields whole values until the connection
    /// ends, applying the patches the server sends and reconnecting
    /// once per gap for a fresh snapshot (see [`DeltaStream`]). No other
    /// reconnect; use [`FlowerClient::subscribe`] for that.
    pub async fn watch_deltas(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &serde_json::Value,
        options: &WatchOptions,
    ) -> Result<DeltaStream, FlowerError> {
        self.open_delta_stream(
            db,
            module,
            name,
            Arc::new(WatchArgs::Json(args.clone())),
            options,
            0,
        )
        .await
    }
    pub(crate) async fn open_delta_stream(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: Arc<WatchArgs>,
        options: &WatchOptions,
        gaps: u32,
    ) -> Result<DeltaStream, FlowerError> {
        let mut request = Reopen::new(self, db, module, name, args, options);
        let deltas = gaps < MAX_GAPS;
        let stream = request.open(deltas).await?;
        let mut stream = DeltaStream::new(stream, Some(request), deltas);
        stream.gaps = gaps;
        Ok(stream)
    }

    /// Open one typed watch: yields decoded values until it ends.
    /// Each result uses the same [literal JSON field handling](Self::query)
    /// as a unary query.
    pub async fn watch<T: DeserializeOwned + 'static>(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &serde_json::Value,
        options: &WatchOptions,
    ) -> Result<ValueWatch<T>, FlowerError> {
        Ok(ValueWatch {
            deltas: self.watch_deltas(db, module, name, args, options).await?,
            marker: PhantomData,
        })
    }

    /// Open a reconnecting typed subscription. Connections open
    /// lazily on the first `next`.
    /// Each result uses the same [literal JSON field handling](Self::query)
    /// as a unary query.
    pub fn subscribe<T: DeserializeOwned + 'static>(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &serde_json::Value,
        options: &SubscribeOptions,
    ) -> Subscription<T> {
        Subscription {
            request: Reopen::new(
                self,
                db,
                module,
                name,
                Arc::new(WatchArgs::Json(args.clone())),
                &options.watch,
            ),
            options: options.clone(),
            deltas: None,
            max_revision: None,
            history: None,
            fresh: true,
            reconnects: 0,
            backoff: None,
            waiting_since: None,
            done: false,
            marker: PhantomData,
        }
    }

    /// Resolve on the first update satisfying the predicate.
    pub async fn wait_until<T, F>(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &serde_json::Value,
        predicate: F,
        options: &SubscribeOptions,
    ) -> Result<Update<T>, FlowerError>
    where
        T: DeserializeOwned + 'static,
        F: FnMut(&T) -> bool,
    {
        let mut subscription = self.subscribe(db, module, name, args, options);
        let mut predicate = predicate;
        loop {
            match subscription.next().await {
                None => {
                    return Err(FlowerError::RetryExhausted(
                        "subscription ended".to_string(),
                    ));
                }
                Some(Err(error)) => return Err(error),
                Some(Ok(update)) => {
                    if predicate(&update.value) {
                        return Ok(update);
                    }
                }
            }
        }
    }

    /// Resolve on the first truthy dynamic-JSON update. Null, false,
    /// zero, empty string, array and object are falsy; everything
    /// else is truthy.
    pub async fn wait_until_truthy(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &serde_json::Value,
        options: &SubscribeOptions,
    ) -> Result<Update<serde_json::Value>, FlowerError> {
        self.wait_until(db, module, name, args, truthy, options)
            .await
    }
}

/// Dynamic-JSON truthiness for [`FlowerClient::wait_until_truthy`].
fn truthy(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Null => false,
        serde_json::Value::Bool(flag) => *flag,
        serde_json::Value::Number(number) => {
            number.as_i64().is_some_and(|n| n != 0)
                || number.as_u64().is_some_and(|n| n != 0)
                || number.as_f64().is_some_and(|n| n != 0.0)
        }
        serde_json::Value::String(text) => !text.is_empty(),
        serde_json::Value::Array(items) => !items.is_empty(),
        serde_json::Value::Object(fields) => !fields.is_empty(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flower_sdk::value::MAX_VALUE_DEPTH;
    use serde_json::json;

    /// Feed chunks and collect every dispatched event.
    fn parse(limit: usize, chunks: &[&[u8]]) -> Vec<Result<Wire, FlowerError>> {
        let mut parser = SseParser::new(limit);
        let mut out = Vec::new();
        for chunk in chunks {
            parser.push(chunk);
            while let Some(event) = parser.pop() {
                out.push(event);
            }
        }
        out
    }

    fn revision(event: &Result<Wire, FlowerError>) -> u64 {
        match event {
            Ok(Wire::Value {
                reset: false,
                revision,
                ..
            }) => *revision,
            other => panic!("expected a snapshot, got {other:?}"),
        }
    }

    /// A stream over canned SSE text that cannot reconnect.
    fn canned(text: &str) -> DeltaStream {
        let chunk: Result<Vec<u8>, FlowerError> = Ok(text.as_bytes().to_vec());
        DeltaStream::new(
            Box::pin(futures_util::stream::iter(vec![chunk])),
            None,
            true,
        )
    }

    #[test]
    fn only_a_leading_utf8_bom_is_ignored_even_across_chunks() {
        let events = parse(
            1024,
            &[
                b"\xef",
                b"\xbb",
                b"\xbfevent: snapshot\ndata: {\"revision\":1,\"value\":1}\n\n",
                b"\xef\xbb\xbfevent: snapshot\ndata: {\"revision\":2,\"value\":2}\n\n",
            ],
        );
        assert_eq!(events.len(), 1);
        assert_eq!(revision(&events[0]), 1);
    }

    #[test]
    fn watch_values_and_failure_details_keep_literal_field_names() {
        let snapshot = br#"{"revision":7,"value":{"$serde_json::private::RawValue":"null"}}"#;
        let Wire::Value { value, .. } = decode_value(snapshot, false).unwrap() else {
            panic!("expected a snapshot");
        };
        assert_eq!(value["$serde_json::private::RawValue"], "null");
        let error =
            br#"{"code":"refusal","message":"no","details":{"$serde_json::private::RawValue":42}}"#;
        let FlowerError::Http(problem) = stream_error(error) else {
            panic!("expected a watch failure");
        };
        assert_eq!(
            problem.details.unwrap()["$serde_json::private::RawValue"],
            42
        );
    }

    fn nested(depth: usize, leaf: u64) -> serde_json::Value {
        (0..depth).fold(json!(leaf), |value, _| {
            serde_json::Value::Array(vec![value])
        })
    }

    #[test]
    fn terminal_watch_errors_retain_deep_problem_details() {
        let details = nested(MAX_VALUE_DEPTH, 7);
        let error = json!({"problem": {
            "status": 422, "code": "refusal", "message": "no", "origin": "application",
            "execution": "decided", "retryable": false, "details": details,
        }});
        let FlowerError::Http(problem) = stream_error(&serde_json::to_vec(&error).unwrap()) else {
            panic!("expected a terminal watch failure");
        };
        assert_eq!(problem.details.unwrap(), details);
    }

    #[tokio::test]
    async fn watch_framing_keeps_the_full_guest_depth_for_snapshots_and_patches() {
        let first = nested(MAX_VALUE_DEPTH, 1);
        let next = nested(MAX_VALUE_DEPTH, 2);
        let snapshot = json!({"revision": 1, "id": 1, "value": first});
        let patch = json!({
            "revision": 2, "id": 2, "base": 1,
            "patch": [{"op": "replace", "path": "", "value": next}],
        });
        let mut stream = canned(&format!(
            "event: snapshot\ndata: {snapshot}\n\nevent: patch\ndata: {patch}\n\n"
        ));
        for expected in [first, next] {
            let WatchEvent::Snapshot { value, .. } = stream.next_event().await.unwrap().unwrap()
            else {
                panic!("expected a snapshot");
            };
            assert_eq!(value, expected);
        }
    }

    #[test]
    fn watch_envelope_space_cannot_extend_the_application_value() {
        let snapshot = json!({"revision": 1, "value": nested(MAX_VALUE_DEPTH + 1, 1)});
        assert!(matches!(
            decode_value(&serde_json::to_vec(&snapshot).unwrap(), false),
            Err(FlowerError::Decode(_))
        ));
        // A replacement may fit by itself but exceed the limit at its destination.
        let mut value = json!({});
        for (levels, valid) in [(MAX_VALUE_DEPTH - 1, true), (MAX_VALUE_DEPTH, false)] {
            let operation = json!({"op": "add", "path": "/a~1b", "value": nested(levels, 2)});
            assert_eq!(apply_patch(&mut value, &[operation]).is_ok(), valid);
        }
    }

    #[test]
    fn patches_apply_rfc_6902_operations() {
        let mut value = serde_json::json!({"a/b": {"~": 1}, "list": [1, 2, 3], "gone": true});
        let operations = serde_json::json!([
            {"op": "replace", "path": "/a~1b/~0", "value": 2},
            {"op": "remove", "path": "/list/0"},
            {"op": "add", "path": "/list/2", "value": 4},
            {"op": "add", "path": "/list/-", "value": 5},
            {"op": "remove", "path": "/gone"},
            {"op": "add", "path": "/new", "value": null}
        ]);
        apply_patch(&mut value, operations.as_array().unwrap()).unwrap();
        assert_eq!(
            value,
            serde_json::json!({"a/b": {"~": 2}, "list": [2, 3, 4, 5], "new": null})
        );
        let mut whole = serde_json::json!(1);
        apply_patch(
            &mut whole,
            &[serde_json::json!({"op": "replace", "path": "", "value": [true]})],
        )
        .unwrap();
        assert_eq!(whole, serde_json::json!([true]));
        for bad in [
            serde_json::json!({"op": "move", "from": "/a", "path": "/b"}),
            serde_json::json!({"op": "remove", "path": "/missing"}),
            serde_json::json!({"op": "remove", "path": "", "value": 1}),
            serde_json::json!({"op": "replace", "path": "/missing", "value": 1}),
            serde_json::json!({"op": "add", "path": "/list/9", "value": 1}),
            serde_json::json!({"op": "add", "path": "/nowhere/x", "value": 1}),
            serde_json::json!({"op": "add", "path": "/list"}),
        ] {
            let mut value = serde_json::json!({"list": []});
            assert!(
                apply_patch(&mut value, std::slice::from_ref(&bad)).is_err(),
                "{bad}"
            );
        }
    }

    #[tokio::test]
    async fn streams_apply_patches_to_the_value_they_hold() {
        let mut stream = canned(concat!(
            "event: snapshot\ndata: {\"revision\":1,\"id\":10,\"value\":{\"n\":1}}\n\n",
            "event: patch\ndata: {\"revision\":2,\"id\":11,\"base\":10,",
            "\"patch\":[{\"op\":\"replace\",\"path\":\"/n\",\"value\":2}]}\n\n",
            "event: patch\ndata: {\"revision\":3,\"id\":12,\"base\":11,",
            "\"patch\":[{\"op\":\"add\",\"path\":\"/m\",\"value\":true}]}\n\n",
        ));
        let mut seen = Vec::new();
        while let Some(event) = stream.next_event().await {
            match event.unwrap() {
                WatchEvent::Snapshot { revision, value } => seen.push((revision, value)),
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(
            seen,
            vec![
                (1, serde_json::json!({"n": 1})),
                (2, serde_json::json!({"n": 2})),
                (3, serde_json::json!({"n": 2, "m": true})),
            ]
        );
    }

    #[tokio::test]
    async fn streams_that_cannot_reconnect_surface_gaps() {
        // The patch names a value the stream never held.
        let mut stream = canned(concat!(
            "event: snapshot\ndata: {\"revision\":1,\"id\":10,\"value\":1}\n\n",
            "event: patch\ndata: {\"revision\":2,\"id\":12,\"base\":11,\"patch\":[]}\n\n",
        ));
        assert!(matches!(
            stream.next_event().await,
            Some(Ok(WatchEvent::Snapshot { revision: 1, .. }))
        ));
        assert!(matches!(
            stream.next_event().await,
            Some(Err(FlowerError::Decode(message))) if message.contains("base 11")
        ));
        assert!(stream.next_event().await.is_none());
    }

    #[test]
    fn sse_dispatches_crlf_framed_events() {
        let events = parse(
            1024,
            &[b"event: snapshot\r\ndata: {\"revision\":1,\"value\":null}\r\n\r\n:keepalive\r\n\r\nevent: snapshot\r\ndata: {\"revision\":2,\"value\":null}\r\n\r\n"],
        );
        assert_eq!(events.iter().map(revision).collect::<Vec<_>>(), vec![1, 2]);
    }

    #[test]
    fn sse_dispatches_lone_cr_framed_events() {
        let events = parse(
            1024,
            &[b"event: snapshot\rdata: {\"revision\":3,\"value\":true}\r\revent: snapshot\rdata: {\"revision\":4,\"value\":false}\r\r"],
        );
        assert_eq!(events.iter().map(revision).collect::<Vec<_>>(), vec![3, 4]);
    }

    #[test]
    fn sse_pairs_crlf_split_across_chunks() {
        // A CR ending one chunk and the LF starting the next form one
        // line break, not a blank line that would dispatch early.
        let events = parse(
            1024,
            &[
                b"event: snapshot\r",
                b"\ndata: {\"revision\":5,",
                b"\"value\":1}\r",
                b"\n\r",
                b"\n",
            ],
        );
        assert_eq!(events.iter().map(revision).collect::<Vec<_>>(), vec![5]);
    }

    #[test]
    fn sse_joins_data_lines_and_ignores_unknown_fields() {
        let events = parse(
            1024,
            &[b"id: 7\nretry: 10\nevent:reset\ndata:{\"revision\":6,\ndata: \"value\":[1]}\n\n"],
        );
        assert_eq!(events.len(), 1);
        assert!(matches!(
            &events[0],
            Ok(Wire::Value { reset: true, revision: 6, id: None, value, .. })
                if *value == serde_json::json!([1])
        ));
        // Comment-only blocks and data-less events dispatch nothing.
        assert!(parse(1024, &[b": ping\n\nevent: snapshot\n\n"]).is_empty());
    }

    #[test]
    fn sse_bounds_oversized_events_and_recovers() {
        let mut parser = SseParser::new(64);
        parser.push(b"event: snapshot\ndata: ");
        for _ in 0..100 {
            parser.push(&[b'x'; 50]);
            assert!(
                parser.buffered() <= 64,
                "buffer grew to {}",
                parser.buffered()
            );
        }
        parser.push(b"\n\nevent: snapshot\ndata: {\"revision\":9,\"value\":0}\n\n");
        assert!(matches!(parser.pop(), Some(Err(FlowerError::Decode(_)))));
        assert_eq!(revision(&parser.pop().unwrap()), 9);
        assert!(parser.pop().is_none());
    }

    #[tokio::test]
    async fn watch_event_limit_survives_eof_and_patch_resync() {
        use crate::testing::{MockReply, MockTransport};

        assert!(
            FlowerClient::builder("http://mock")
                .max_watch_event_bytes(0)
                .build()
                .is_err()
        );
        let large = format!(
            "event: snapshot\ndata: {{\"revision\":1,\"value\":\"{}\"}}\n\n",
            "x".repeat(100)
        );
        let small = "event: snapshot\ndata: {\"revision\":2,\"value\":42}\n\n";
        let gap = "event: patch\ndata: {\"revision\":3,\"base\":8,\"id\":9,\"patch\":[]}\n\n";
        let transport = MockTransport::scripted([
            MockReply::events(&large),
            MockReply::events(&format!("{large}{gap}")),
            MockReply::events(&format!("{large}{small}")),
        ]);
        let client = FlowerClient::builder("http://mock")
            .transport(transport.clone())
            .max_watch_event_bytes(80)
            .build()
            .unwrap();
        let mut subscription = client.subscribe::<u64>(
            "db",
            "app",
            "get",
            &serde_json::Value::Null,
            &SubscribeOptions::default(),
        );
        for connections in 1..=3 {
            assert!(matches!(
                subscription.next().await,
                Some(Err(FlowerError::Decode(message))) if message.contains("80 bytes")
            ));
            assert_eq!(transport.requests().len(), connections);
        }
        assert_eq!(subscription.next().await.unwrap().unwrap().value, 42);
    }

    #[test]
    fn sse_discards_unterminated_trailing_event() {
        let mut parser = SseParser::new(1024);
        parser.push(b"event: snapshot\ndata: {\"revision\":1,\"value\":0}\n");
        assert!(parser.pop().is_none());
    }
}
