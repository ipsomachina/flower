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
use std::sync::Arc;
use std::time::Duration;

use flower_sdk::value::MAX_VALUE_DEPTH;
use futures_util::StreamExt;
use serde::{Deserialize, Deserializer, de::DeserializeOwned};
use serde_json::value::RawValue;

use crate::client::{Envelope, FlowerClient, QueryResult, status_error};
use crate::error::FlowerError;
use crate::retry::{Retry, backoff};
use crate::transport::{ByteStream, Credentials};

/// Bound on one buffered SSE event (field lines plus data) in bytes.
/// Larger events are discarded and surface as one decode error.
const MAX_EVENT_BYTES: usize = 16 * 1024 * 1024;
// A refused request already has a usable status. Give up collecting optional
// details if a custom transport repeatedly returns empty buffers without progress.
const MAX_EMPTY_REFUSAL_READS: usize = 64;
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
    /// arrive within this long. Defaults to 45 s.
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
) -> flower_protocol::ReadToken {
    flower_protocol::ReadToken {
        version: flower_protocol::VERSION,
        database: database.into(),
        group: history.group.clone(),
        incarnation: history.incarnation,
        revision: flower_protocol::Revision(revision),
        position: flower_protocol::LogPosition(0),
    }
}

/// Whether a failure may clear on reconnect.
fn transient(error: &FlowerError) -> bool {
    error.is_transient()
}

pub(crate) enum WatchArgs {
    Json(serde_json::Value),
    Typed(Box<serde_json::value::RawValue>),
    /// A page watch uses the same event, patch and gap recovery machinery.
    Page(crate::pagination::PageRequest),
}
impl From<Box<serde_json::value::RawValue>> for WatchArgs {
    fn from(raw: Box<serde_json::value::RawValue>) -> Self {
        Self::Typed(raw)
    }
}

/// The watch request: the query's call fields, asking for deltas when
/// `deltas`.
fn watch_body(
    db: &str,
    module: &str,
    name: &str,
    args: &impl serde::Serialize,
    deltas: bool,
) -> Result<Vec<u8>, FlowerError> {
    serde_json::to_vec(&flower_protocol::request::WatchRequest {
        call: flower_protocol::request::QueryRequest::with_args(db, module, name, args),
        deltas,
        watch_envelope: Some(2),
    })
    .map_err(|error| FlowerError::Decode(error.to_string()))
}

/// Map a non-200 connect status with its drained body. Overload
/// statuses keep their status code so reconnects treat them as
/// transient.
fn connect_error(status: u16, body: &[u8]) -> FlowerError {
    if status == 503
        && flower_protocol::Problem::from_body(status, body, None).origin
            == flower_protocol::Origin::Host
        && let Ok(envelope) = serde_json::from_slice::<Envelope>(body)
        && envelope.code.as_deref() == Some("forward")
    {
        return FlowerError::Forward {
            leader: envelope.leader,
        };
    }
    let Ok((frame, deep)) = decode_frame::<WatchErrorFrame>(body) else {
        return status_error(status, body);
    };
    let Ok(problem) = frame.into_problem(deep) else {
        // The transport still establishes the status (including revocation),
        // but contradictory envelope fields cannot supply a declared failure.
        return status_error(status, &[]);
    };
    if problem.status != status {
        return status_error(status, &[]);
    }
    if status == 422 && problem.origin == flower_protocol::Origin::Application {
        return FlowerError::Business {
            code: problem.code,
            message: problem.message,
            details: problem.details,
            revision: None,
            position: None,
            receipt_recorded: false,
        };
    }
    FlowerError::Http(Box::new(problem))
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
/// [`Wire`]: one dispatched snapshot, patch or terminal error.
struct SseParser {
    /// Maximum buffered bytes per event.
    limit: usize,
    /// A UTF-8 BOM is recognized only at the start of the connection.
    first_line: bool,
    /// Bytes in this SSE block, counting one LF per nonempty line.
    block_bytes: usize,
    /// The current line, without its terminator.
    line: Vec<u8>,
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
#[derive(Debug)]
enum Wire {
    End(FlowerError),
    Snapshot(SnapshotFrame),
    Patch(PatchFrame),
    InvalidPatch(String),
}

#[derive(Debug, Deserialize)]
struct SnapshotFrame {
    revision: u64,
    id: u64,
    // Required on the wire, with explicit null for an uninitialized history.
    #[serde(deserialize_with = "Option::deserialize")]
    history: Option<flower_protocol::WatchHistory>,
    #[serde(deserialize_with = "application_value")]
    value: serde_json::Value,
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
struct PatchFrame {
    revision: u64,
    id: u64,
    base: u64,
    patch: Vec<PatchOperation>,
}

#[derive(Clone, Debug, PartialEq)]
enum PatchOperation {
    Add {
        path: String,
        value: serde_json::Value,
    },
    Remove {
        path: String,
    },
    Replace {
        path: String,
        value: serde_json::Value,
    },
}

// Decode application numbers from their original tokens. Frame metadata
// continues to use u64, including ids and revisions above 2^53.
fn application_value<'de, D: Deserializer<'de>>(input: D) -> Result<serde_json::Value, D::Error> {
    let raw = <&RawValue>::deserialize(input)?;
    flower_protocol::json::application_json(raw.get().as_bytes()).map_err(serde::de::Error::custom)
}

impl<'de> Deserialize<'de> for PatchOperation {
    fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        // A present JSON null is a replacement value. A missing field is not.
        fn present<'de, D: Deserializer<'de>>(
            input: D,
        ) -> Result<Option<serde_json::Value>, D::Error> {
            application_value(input).map(Some)
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "lowercase")]
        enum Op {
            Add,
            Remove,
            Replace,
        }
        #[derive(Deserialize)]
        struct Fields {
            op: Op,
            path: String,
            #[serde(default, deserialize_with = "present")]
            value: Option<serde_json::Value>,
        }
        let Fields { op, path, value } = Fields::deserialize(input)?;
        match (op, value) {
            (Op::Add, Some(value)) => Ok(Self::Add { path, value }),
            (Op::Replace, Some(value)) => Ok(Self::Replace { path, value }),
            (Op::Remove, _) => Ok(Self::Remove { path }),
            _ => Err(serde::de::Error::missing_field("value")),
        }
    }
}

impl SseParser {
    /// A parser bounding each event at `limit` bytes.
    fn new(limit: usize) -> Self {
        SseParser {
            limit,
            first_line: true,
            block_bytes: 0,
            line: Vec::new(),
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
        self.block_bytes = self.block_bytes.saturating_add(bytes.len());
        if self.block_bytes > self.limit {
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
            &line
        };
        if !std::mem::take(&mut self.line_seen) {
            self.block_bytes = 0;
            self.dispatch();
            return;
        }
        self.block_bytes = self.block_bytes.saturating_add(1);
        if self.block_bytes > self.limit {
            self.overflow();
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
            b"error" => Ok(Wire::End(stream_error(&data))),
            b"snapshot" => decode_value(&data),
            b"patch" => Ok(match decode_frame(&data) {
                Ok((patch, _)) => Wire::Patch(patch),
                Err(error) => Wire::InvalidPatch(error.to_string()),
            }),
            // Unknown events are forward-compatible noise.
            _ => return,
        };
        self.ready.push_back(event);
    }
}

/// Read the authoritative details from the problem once. The top-level copy
/// in a watch refusal can be skipped without building another value.
#[derive(Deserialize)]
struct WatchErrorFrame {
    ok: bool,
    code: String,
    message: String,
    problem: flower_protocol::Problem,
}

impl WatchErrorFrame {
    fn into_problem(self, deep: bool) -> Result<flower_protocol::Problem, FlowerError> {
        if self.ok || self.code != self.problem.code || self.message != self.problem.message {
            return Err(FlowerError::Decode(
                "inconsistent watch error envelope".into(),
            ));
        }
        self.problem.validate().map_err(FlowerError::Decode)?;
        if deep
            && self
                .problem
                .details
                .as_ref()
                .is_some_and(|value| !fits_depth(value, 0))
        {
            return Err(FlowerError::Decode(
                "watch error details exceed Flower's depth limit".into(),
            ));
        }
        Ok(self.problem)
    }
}

fn stream_error(data: &[u8]) -> FlowerError {
    let problem = decode_frame::<WatchErrorFrame>(data)
        .map_err(|error| FlowerError::Decode(format!("watch error: {error}")))
        .and_then(|(frame, deep)| frame.into_problem(deep));
    match problem {
        Ok(problem) => FlowerError::Http(Box::new(problem)),
        Err(error) => error,
    }
}

// A Flower value can reach serde_json's default depth limit before accounting
// for the envelope, operation list and operation object. Keep the default fast
// path and retry only if the container stack of the entire frame fits.
fn bounded_deep_frame(data: &[u8]) -> bool {
    let mut depth = 0usize;
    let mut max_depth = 0;
    let mut quoted = false;
    let mut bytes = data.iter().copied();
    while let Some(byte) = bytes.next() {
        match (quoted, byte) {
            (true, b'\\') => {
                bytes.next();
            }
            (_, b'"') => quoted = !quoted,
            (false, b'[' | b'{') => {
                depth += 1;
                // An empty container can itself occur at maximum value depth.
                if depth > MAX_VALUE_DEPTH + 4 {
                    return false;
                }
                max_depth = max_depth.max(depth);
            }
            (false, b']' | b'}') => {
                let Some(next) = depth.checked_sub(1) else {
                    return false;
                };
                depth = next;
            }
            _ => {}
        }
    }
    depth == 0 && !quoted && max_depth >= MAX_VALUE_DEPTH
}

fn decode_frame<T: DeserializeOwned>(data: &[u8]) -> serde_json::Result<(T, bool)> {
    match serde_json::from_slice(data) {
        Ok(value) => Ok((value, false)),
        Err(error) if error.is_syntax() && bounded_deep_frame(data) => {
            let mut de = serde_json::Deserializer::from_slice(data);
            de.disable_recursion_limit();
            let value = T::deserialize(&mut de)?;
            de.end()?;
            Ok((value, true))
        }
        Err(error) => Err(error),
    }
}

fn fits_depth(value: &serde_json::Value, depth: usize) -> bool {
    depth <= MAX_VALUE_DEPTH
        && match value {
            serde_json::Value::Object(map) => map.values().all(|v| fits_depth(v, depth + 1)),
            serde_json::Value::Array(items) => items.iter().all(|v| fits_depth(v, depth + 1)),
            _ => true,
        }
}

/// Decode the value and its history together. A single body chunk can queue
/// several histories before the application asks for the first value.
fn decode_value(data: &[u8]) -> Result<Wire, FlowerError> {
    let (snapshot, deep) = decode_frame::<SnapshotFrame>(data)
        .map_err(|error| FlowerError::Decode(format!("watch snapshot: {error}")))?;
    if deep && !fits_depth(&snapshot.value, 0) {
        return Err(FlowerError::Decode(
            "watch snapshot exceeds Flower's depth limit".into(),
        ));
    }
    if let Some(history) = &snapshot.history {
        history.validate().map_err(FlowerError::Decode)?;
    }
    Ok(Wire::Snapshot(snapshot))
}

/// Consume the replacement values into the private tree. Any failure discards
/// this baseline before another event can be delivered.
fn apply_patch(
    value: &mut serde_json::Value,
    operations: Vec<PatchOperation>,
) -> Result<(), String> {
    if operations.len() > 256 {
        return Err("too many watch patch operations".into());
    }
    let mut remaining = 64 * 1024usize;
    for operation in operations {
        let path = match &operation {
            PatchOperation::Add { path, .. }
            | PatchOperation::Remove { path }
            | PatchOperation::Replace { path, .. } => path,
        };
        if path.len() > 16 * 1024 || path.len() > remaining {
            return Err("watch patch exceeds pointer budget".into());
        }
        remaining -= path.len();
        let depth = path.bytes().filter(|&b| b == b'/').count();
        let fits = match &operation {
            PatchOperation::Add { value, .. } | PatchOperation::Replace { value, .. } => {
                fits_depth(value, depth)
            }
            PatchOperation::Remove { .. } => depth <= MAX_VALUE_DEPTH,
        };
        if !fits {
            return Err("watch patch exceeds Flower's depth limit".into());
        }
        if path.is_empty() {
            match operation {
                PatchOperation::Add { value: new, .. }
                | PatchOperation::Replace { value: new, .. } => *value = new,
                PatchOperation::Remove { .. } => return Err("cannot remove the whole value".into()),
            }
            continue;
        }
        if path
            .match_indices('~')
            .any(|(i, _)| !matches!(path.as_bytes().get(i + 1), Some(b'0' | b'1')))
        {
            return Err("invalid JSON pointer escape".into());
        }
        let (parent, last) = path.rsplit_once('/').ok_or("invalid JSON pointer")?;
        let key = last.replace("~1", "/").replace("~0", "~");
        let target = value.pointer_mut(parent).ok_or("missing patch parent")?;
        match target {
            serde_json::Value::Object(fields) => match operation {
                PatchOperation::Add { value, .. } => {
                    fields.insert(key, value);
                }
                PatchOperation::Replace { value, .. } => {
                    *fields.get_mut(&key).ok_or("missing replace target")? = value;
                }
                PatchOperation::Remove { .. } => {
                    fields.remove(&key).ok_or("missing remove target")?;
                }
            },
            serde_json::Value::Array(items) => {
                let index = if key == "-" && matches!(operation, PatchOperation::Add { .. }) {
                    items.len()
                } else {
                    if key.starts_with('+') || key.len() > 1 && key.starts_with('0') {
                        return Err("invalid patch array index".into());
                    }
                    key.parse::<usize>()
                        .map_err(|_| "invalid patch array index")?
                };
                match operation {
                    PatchOperation::Add { value, .. } if index <= items.len() => {
                        items.insert(index, value)
                    }
                    PatchOperation::Replace { value, .. } if index < items.len() => {
                        items[index] = value
                    }
                    PatchOperation::Remove { .. } if index < items.len() => {
                        items.remove(index);
                    }
                    _ => return Err("patch array index out of bounds".into()),
                }
            }
            _ => return Err("patch path descends into a scalar".into()),
        }
    }
    Ok(())
}

/// One step of a watch connection.
pub(crate) enum Frame {
    /// A dispatched event, or a decode or transport failure.
    Event(Result<WatchEvent, FlowerError>),
    /// Bytes arrived without completing an event: heartbeats,
    /// comments or part of an event. Proof the connection lives.
    Activity,
    /// The patch baseline is missing. Reopen with this consecutive gap count.
    Resynchronizing(u32),
}

/// What reopening a watch connection needs.
struct Reopen {
    client: FlowerClient,
    db: String,
    module: String,
    name: String,
    args: Arc<WatchArgs>,
    options: WatchOptions,
}

/// The snapshot actually delivered on this connection. Snapshot-only deliveries keep metadata without an extra copy of the value.
struct Delivered {
    id: u64,
    revision: u64,
    history: Option<flower_protocol::WatchHistory>,
    value: Option<serde_json::Value>,
}

/// A raw watch: one logical watch yielding whole values. Patches apply
/// to the value it holds; a gap reopens the connection once for a fresh
/// snapshot, yielded as [`WatchEvent::Reset`].
pub struct DeltaStream {
    // None during a gap reopen or after termination.
    stream: Option<ByteStream>,
    parser: SseParser,
    finished: bool,
    current: Option<Delivered>,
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
            .field("finished", &self.finished)
            .field("deltas", &self.deltas)
            .field("gaps", &self.gaps)
            .finish()
    }
}

impl DeltaStream {
    /// Parse a connected body stream.
    fn new(stream: ByteStream, reopen: Option<Reopen>, deltas: bool) -> Self {
        DeltaStream {
            stream: Some(stream),
            parser: SseParser::new(MAX_EVENT_BYTES),
            finished: false,
            current: None,
            reopen,
            deltas,
            gaps: 0,
            resynced: false,
        }
    }

    pub(crate) fn history(&self) -> Option<&flower_protocol::WatchHistory> {
        self.current.as_ref()?.history.as_ref()
    }

    fn discard_connection(&mut self) {
        self.stream = None;
        self.current = None;
        self.parser = SseParser::new(MAX_EVENT_BYTES);
    }

    fn finish(&mut self) {
        self.discard_connection();
        self.finished = true;
    }

    /// Poll the next event: `None` is a clean EOF.
    pub async fn next_event(&mut self) -> Option<Result<WatchEvent, FlowerError>> {
        loop {
            if self.finished && self.parser.ready.is_empty() {
                return None;
            }
            let cancel = self.reopen.as_ref().and_then(|r| r.options.cancel.clone());
            let next = if let Some(cancel) = cancel {
                tokio::select! {biased;()=cancel.cancelled()=>{
                    self.finish();
                    return Some(Err(FlowerError::Cancelled));
                },next=self.next_frame()=>next}
            } else {
                self.next_frame().await
            };
            if let Frame::Event(event) = next? {
                return Some(event);
            }
        }
    }

    /// Poll one step: a buffered event, else the next chunk read.
    /// Cancel-safe while reading: a dropped poll loses no bytes. A
    /// dropped gap reopen resumes on the next poll with the old body and
    /// queued frames already discarded.
    pub(crate) async fn next_frame(&mut self) -> Option<Frame> {
        if let Some(wire) = self.parser.pop() {
            return match self.absorb(wire) {
                Ok(event) => Some(Frame::Event(Ok(event))),
                Err(Gap::Event(error)) => Some(Frame::Event(Err(error))),
                Err(Gap::Resync(reason)) if !self.deltas || self.reopen.is_none() => {
                    let message = if self.deltas {
                        format!("{reason}; reconnect to resync")
                    } else {
                        "unexpected patch on snapshot-only watch".into()
                    };
                    self.finish();
                    Some(Frame::Event(Err(FlowerError::Decode(message))))
                }
                Err(Gap::Resync(_)) => {
                    // Release the old transport lane before opening its replacement.
                    self.discard_connection();
                    self.gaps += 1;
                    self.deltas = self.gaps < MAX_GAPS;
                    self.resynced = true;
                    Some(Frame::Resynchronizing(self.gaps))
                }
            };
        }
        if self.finished {
            return None;
        }
        if self.stream.is_none() {
            let reopen = self
                .reopen
                .as_ref()
                .expect("a gap requires a reopen request");
            match reopen
                .client
                .open_watch(
                    &reopen.db,
                    &reopen.module,
                    &reopen.name,
                    &reopen.args,
                    &reopen.options,
                    self.deltas,
                )
                .await
            {
                Ok(stream) => self.stream = Some(stream),
                Err(error) => {
                    self.finish();
                    return Some(Frame::Event(Err(error)));
                }
            }
        }
        let stream = self.stream.as_mut().expect("open above");
        let chunk = loop {
            let chunk = stream.next().await;
            if !matches!(&chunk, Some(Ok(bytes)) if bytes.is_empty()) {
                break chunk;
            }
            // An empty transport read supplies no proof of liveness. Let cancellation
            // and the stall timer run even when a transport keeps returning empty buffers.
            tokio::task::yield_now().await;
        };
        match chunk {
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
            Ok(Wire::End(error)) => {
                self.finish();
                Err(Gap::Event(error))
            }
            // A decode failure loses an event, which may be a value the
            // next patch builds on: forget the value so that patch resyncs.
            Err(error) => {
                self.current = None;
                Err(Gap::Event(error))
            }
            Ok(Wire::Snapshot(SnapshotFrame {
                revision,
                id,
                value,
                history,
            })) => {
                let changed = self
                    .current
                    .as_ref()
                    .is_some_and(|last| last.history != history);
                self.current = Some(Delivered {
                    id,
                    revision,
                    history,
                    value: self.deltas.then(|| value.clone()),
                });
                let reset = std::mem::take(&mut self.resynced) || changed;
                Ok(if reset {
                    WatchEvent::Reset { revision, value }
                } else {
                    WatchEvent::Snapshot { revision, value }
                })
            }
            Ok(Wire::InvalidPatch(reason)) => {
                self.current = None;
                Err(Gap::Resync(reason))
            }
            Ok(Wire::Patch(PatchFrame {
                revision,
                id,
                base,
                patch,
            })) => {
                let Some(last) = &mut self.current else {
                    return Err(Gap::Resync(format!(
                        "watch patch {id} names base {base}, but no value is held"
                    )));
                };
                if last.id != base || base == id || revision < last.revision {
                    let reason = format!(
                        "invalid watch patch {id} at revision {revision} with base {base}, holding {:?} at {}",
                        last.id, last.revision
                    );
                    self.current = None;
                    return Err(Gap::Resync(reason));
                }
                let Some(value) = &mut last.value else {
                    return Err(Gap::Resync(format!(
                        "watch patch {id} has no negotiated baseline"
                    )));
                };
                if let Err(error) = apply_patch(value, patch) {
                    self.current = None;
                    return Err(Gap::Resync(format!(
                        "watch patch {id} does not apply: {error}"
                    )));
                }
                last.id = id;
                last.revision = revision;
                self.gaps = 0;
                Ok(WatchEvent::Snapshot {
                    revision,
                    value: value.clone(),
                })
            }
        }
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

impl<T: DeserializeOwned> ValueWatch<T> {
    /// Poll the next decoded value: `None` is a clean EOF.
    pub async fn next(&mut self) -> Option<Result<QueryResult<T>, FlowerError>> {
        self.next_with(serde_json::from_value).await
    }

    pub(crate) async fn next_with<R>(
        &mut self,
        decode: fn(serde_json::Value) -> Result<R, serde_json::Error>,
    ) -> Option<Result<QueryResult<R>, FlowerError>> {
        match self.deltas.next_event().await? {
            Ok(WatchEvent::Snapshot { value, revision })
            | Ok(WatchEvent::Reset { value, revision }) => Some(
                decode(value)
                    .map(|value| QueryResult {
                        value,
                        staleness: Some(crate::Staleness::Unknown),
                        read_token: self.deltas.history().and_then(|history| {
                            self.deltas
                                .reopen
                                .as_ref()
                                .map(|reopen| watch_token(&reopen.db, history, revision))
                        }),
                    })
                    .map_err(|error| FlowerError::Decode(error.to_string())),
            ),
            Err(error) => Some(Err(error)),
        }
    }
}

/// A reconnecting typed subscription.
pub struct Subscription<T> {
    client: FlowerClient,
    db: String,
    module: String,
    name: String,
    args: Arc<WatchArgs>,
    options: SubscribeOptions,
    deltas: Option<DeltaStream>,
    gaps: u32,
    max_revision: Option<u64>,
    history: Option<flower_protocol::WatchHistory>,
    fresh: bool,
    reconnects: u32,
    done: bool,
    marker: PhantomData<T>,
}

impl<T: DeserializeOwned> Subscription<T> {
    /// Adapt the pull API to a standard futures stream. Dropping it releases its connection.
    pub fn into_stream(self) -> impl futures_util::Stream<Item = Result<Update<T>, FlowerError>> {
        futures_util::stream::unfold(self, |mut subscription| async move {
            subscription.next().await.map(|item| (item, subscription))
        })
    }
    /// Poll the next update: `None` ends the subscription after its
    /// reconnect budget or a deterministic failure.
    pub async fn next(&mut self) -> Option<Result<Update<T>, FlowerError>> {
        self.next_with(serde_json::from_value).await
    }

    pub(crate) async fn next_with<R>(
        &mut self,
        decode: fn(serde_json::Value) -> Result<R, serde_json::Error>,
    ) -> Option<Result<Update<R>, FlowerError>> {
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
                return Some(Err(FlowerError::Cancelled));
            }
            if self.done {
                return None;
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
                        self.sleep_backoff_hint(error.problem().and_then(|p| p.retry_after_ms))
                            .await;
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
                let next = tokio::time::timeout(self.options.stall_timeout, deltas.next_frame());
                if let Some(cancel) = &self.options.watch.cancel {
                    tokio::select! {biased;()=cancel.cancelled()=>{self.done=true;self.deltas=None;return Some(Err(FlowerError::Cancelled));},frame=next=>frame}
                } else {
                    next.await
                }
            };
            self.gaps = deltas.gaps;
            let frame = match frame {
                Ok(frame) => frame,
                Err(_) => {
                    self.deltas = None;
                    if !self.spend_reconnect() {
                        self.done = true;
                        return Some(Err(FlowerError::RetryFailed {
                            last: Box::new(FlowerError::Timeout),
                            attempts: self.reconnects,
                            reason: crate::error::RetryStop::Attempts,
                            execution: flower_protocol::Execution::Unknown,
                        }));
                    }
                    self.sleep_backoff().await;
                    continue;
                }
            };
            let event = match frame {
                Some(Frame::Activity | Frame::Resynchronizing(_)) => continue,
                None => {
                    // Clean EOF (a lagged drop or server close):
                    // reconnect immediately for a fresh snapshot.
                    self.deltas = None;
                    if !self.spend_reconnect() {
                        self.done = true;
                        return None;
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
                    self.sleep_backoff_hint(error.problem().and_then(|p| p.retry_after_ms))
                        .await;
                    continue;
                }
                // One corrupt frame must not kill the subscription.
                Some(Frame::Event(Err(error))) => {
                    if !matches!(error, FlowerError::Decode(_))
                        || self.deltas.as_ref().is_some_and(|stream| stream.finished)
                    {
                        self.done = true;
                    }
                    return Some(Err(error));
                }
                Some(Frame::Event(Ok(event))) => event,
            };
            let (revision, value, reset) = match event {
                WatchEvent::Snapshot { revision, value } => (revision, value, self.fresh),
                WatchEvent::Reset { revision, value } => (revision, value, true),
            };
            let history = self.deltas.as_ref().and_then(|d| d.history().cloned());
            let changed = self.history != history;
            if changed || (self.fresh && history.is_none()) {
                self.max_revision = None;
            }
            self.history = history.clone();
            let reset = reset || changed;
            self.fresh = reset;
            if self.options.monotonic && self.max_revision.is_some_and(|max| revision < max) {
                continue;
            }
            let value = match decode(value) {
                Ok(value) => value,
                Err(error) => return Some(Err(FlowerError::Decode(error.to_string()))),
            };
            self.max_revision = Some(self.max_revision.map_or(revision, |max| max.max(revision)));
            self.fresh = false;
            self.reconnects = 0; // A typed value was actually delivered to the subscriber.
            return Some(Ok(Update {
                revision,
                value,
                reset,
                read_token: history
                    .as_ref()
                    .map(|history| watch_token(&self.db, history, revision)),
                history,
            }));
        }
    }

    /// Open one watch connection.
    async fn connect(&self) -> Result<DeltaStream, FlowerError> {
        self.client
            .open_delta_stream(
                &self.db,
                &self.module,
                &self.name,
                self.args.clone(),
                &self.options.watch,
                self.gaps,
            )
            .await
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

    /// Sleep the reconnect backoff for the spent attempt.
    async fn sleep_backoff(&self) {
        self.sleep_backoff_hint(None).await;
    }
    async fn sleep_backoff_hint(&self, hint: Option<u64>) {
        let policy = self.options.retry.policy().unwrap_or_default();
        let sleep = backoff(&policy, self.reconnects.saturating_sub(1), hint);
        if let Some(cancel) = &self.options.watch.cancel {
            tokio::select! {()=cancel.cancelled()=>{},()=sleep=>{}}
        } else {
            sleep.await;
        }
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
        let deltas = gaps < MAX_GAPS;
        let stream = self
            .open_watch(db, module, name, &args, options, deltas)
            .await?;
        let reopen = Reopen {
            client: self.clone(),
            db: db.to_string(),
            module: module.to_string(),
            name: name.to_string(),
            args,
            options: options.clone(),
        };
        let mut connection = DeltaStream::new(stream, Some(reopen), deltas);
        connection.gaps = gaps;
        Ok(connection)
    }

    /// Open one watch connection's body, asking for deltas when
    /// `deltas`.
    async fn open_watch(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &WatchArgs,
        options: &WatchOptions,
        deltas: bool,
    ) -> Result<ByteStream, FlowerError> {
        let (path, body) = match args {
            WatchArgs::Page(page) => ("/v1/watch-page", page.encode(Some(deltas))?),
            WatchArgs::Json(value) => ("/v1/watch", watch_body(db, module, name, value, deltas)?),
            WatchArgs::Typed(raw) => ("/v1/watch", watch_body(db, module, name, raw, deltas)?),
        };
        let timeout = options.timeout.unwrap_or(self.timeout);
        let credentials = options.credentials.as_ref().or(self.credentials.as_ref());
        let start = tokio::time::Instant::now();
        let request = tokio::time::timeout(
            timeout,
            self.transport.post_stream(path, &body, credentials),
        );
        let response = if let Some(cancel) = &options.cancel {
            tokio::select! { biased; () = cancel.cancelled() => return Err(FlowerError::Cancelled), response = request => response }
        } else {
            request.await
        };
        let response = response.map_err(|_| FlowerError::Timeout)??;
        if response.status != 200 {
            // The status already establishes refusal. A broken or stalled detail
            // body must not turn a 403 into a retryable transport failure.
            let mut stream = response.body;
            let read = async {
                let mut body = Vec::new();
                let mut empty_reads = 0;
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk.ok()?;
                    if chunk.is_empty() {
                        empty_reads += 1;
                        if empty_reads >= MAX_EMPTY_REFUSAL_READS {
                            return None;
                        }
                        tokio::task::yield_now().await;
                        continue;
                    }
                    empty_reads = 0;
                    if chunk.len() > MAX_EVENT_BYTES - body.len() {
                        return None;
                    }
                    body.extend_from_slice(&chunk);
                }
                Some(body)
            };
            let details = tokio::time::timeout(timeout.saturating_sub(start.elapsed()), read);
            let body = if let Some(cancel) = &options.cancel {
                tokio::select! { biased; () = cancel.cancelled() => return Err(FlowerError::Cancelled), result = details => result }
            } else {
                details.await
            }.ok().flatten().unwrap_or_default();
            let error = connect_error(response.status, &body);
            return Err(match error {
                FlowerError::Http(mut p) => {
                    p.retry_after_ms = response.retry_after_ms.or(p.retry_after_ms);
                    FlowerError::Http(p)
                }
                other => other,
            });
        }
        Ok(response.body)
    }

    /// Open one typed watch: yields decoded values until it ends.
    pub async fn watch<T: DeserializeOwned>(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &serde_json::Value,
        options: &WatchOptions,
    ) -> Result<ValueWatch<T>, FlowerError> {
        self.watch_args(db, module, name, WatchArgs::Json(args.clone()), options)
            .await
    }

    pub(crate) async fn watch_args<T: DeserializeOwned>(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: WatchArgs,
        options: &WatchOptions,
    ) -> Result<ValueWatch<T>, FlowerError> {
        Ok(ValueWatch {
            deltas: self
                .open_delta_stream(db, module, name, Arc::new(args), options, 0)
                .await?,
            marker: PhantomData,
        })
    }

    /// Open a reconnecting typed subscription. Connections open
    /// lazily on the first `next`.
    pub fn subscribe<T: DeserializeOwned>(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &serde_json::Value,
        options: &SubscribeOptions,
    ) -> Subscription<T> {
        self.subscribe_args(db, module, name, WatchArgs::Json(args.clone()), options)
    }

    pub(crate) fn subscribe_args<T: DeserializeOwned>(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: WatchArgs,
        options: &SubscribeOptions,
    ) -> Subscription<T> {
        Subscription {
            client: self.clone(),
            db: db.to_string(),
            module: module.to_string(),
            name: name.to_string(),
            args: Arc::new(args),
            options: options.clone(),
            deltas: None,
            gaps: 0,
            max_revision: None,
            history: None,
            fresh: true,
            reconnects: 0,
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
        T: DeserializeOwned,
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
            Ok(Wire::Snapshot(frame)) => frame.revision,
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
    fn contradictory_refusals_do_not_become_declared_watch_failures() {
        for status in [403, 422] {
            let frame = serde_json::json!({
                "ok": false, "code": "OUTER", "message": "refused",
                "problem": {
                    "status": status, "code": "OTHER", "message": "refused",
                    "origin": "application", "execution": "decided", "retryable": false,
                    "details": "untrusted",
                }
            });
            let body = serde_json::to_vec(&frame).unwrap();
            assert!(matches!(stream_error(&body), FlowerError::Decode(_)));
            let refused = connect_error(status, &body);
            let problem = refused.problem().expect("retain the HTTP status");
            assert_eq!(problem.status, status);
            assert_ne!(problem.code, "OTHER");
            assert!(problem.details.is_none());
        }
    }

    #[test]
    fn patches_apply_rfc_6902_operations() {
        fn apply(
            value: &mut serde_json::Value,
            operations: &[serde_json::Value],
        ) -> Result<(), String> {
            let text = serde_json::to_vec(operations).unwrap();
            let ops: Vec<PatchOperation> =
                serde_json::from_slice(&text).map_err(|why| why.to_string())?;
            apply_patch(value, ops)
        }
        let mut value = serde_json::json!({"a/b": {"~": 1}, "list": [1, 2, 3], "gone": true});
        let operations = serde_json::json!([
            {"op": "replace", "path": "/a~1b/~0", "value": 2},
            {"op": "remove", "path": "/list/0"},
            {"op": "add", "path": "/list/2", "value": 4},
            {"op": "add", "path": "/list/-", "value": 5},
            {"op": "remove", "path": "/gone"},
            {"op": "add", "path": "/new", "value": null}
        ]);
        apply(&mut value, operations.as_array().unwrap()).unwrap();
        assert_eq!(
            value,
            serde_json::json!({"a/b": {"~": 2}, "list": [2, 3, 4, 5], "new": null})
        );
        let mut whole = serde_json::json!(1);
        apply(
            &mut whole,
            &[serde_json::json!({"op": "replace", "path": "", "value": [true]})],
        )
        .unwrap();
        assert_eq!(whole, serde_json::json!([true]));
        for bad in [
            serde_json::json!({"op": "move", "from": "/a", "path": "/b"}),
            serde_json::json!({"op": "remove", "path": "/missing"}),
            serde_json::json!({"op": "replace", "path": "/missing", "value": 1}),
            serde_json::json!({"op": "add", "path": "/list/9", "value": 1}),
            serde_json::json!({"op": "add", "path": "/nowhere/x", "value": 1}),
            serde_json::json!({"op": "add", "path": "/list"}),
            serde_json::json!({"op": "remove", "path": "", "value": null}),
            serde_json::json!({"op": "remove", "path": "/list/+0"}),
            serde_json::json!({"op": "remove", "path": "/list/00"}),
            serde_json::json!({"op": "replace", "path": "/~2", "value": 4}),
        ] {
            let mut value = serde_json::json!({"list": [0], "~2": true});
            assert!(
                apply(&mut value, std::slice::from_ref(&bad)).is_err(),
                "{bad}"
            );
        }
    }

    #[tokio::test]
    async fn streams_apply_patches_to_the_value_they_hold() {
        let mut stream = canned(concat!(
            "event: snapshot\ndata: {\"revision\":1,\"history\":null,\"id\":10,\"value\":{\"n\":1}}\n\n",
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
    async fn native_receiver_matches_shared_full_snapshot_oracle() {
        #[derive(serde::Deserialize)]
        struct Frames {
            frames: Vec<String>,
            oracle: Vec<String>,
        }
        let fixture: Frames = serde_json::from_str(include_str!(
            "../../flower-protocol/fixtures/live-watch.json"
        ))
        .unwrap();
        let mut actual = canned(&fixture.frames.concat());
        let mut expected = canned(&fixture.oracle.concat());
        for (i, _) in fixture.frames.iter().enumerate() {
            let Some(Ok(WatchEvent::Snapshot { revision, value })) = actual.next_event().await
            else {
                panic!("expected a reconstructed value")
            };
            let Some(Ok(WatchEvent::Snapshot {
                revision: at,
                value: full,
            })) = expected.next_event().await
            else {
                panic!("expected a complete snapshot")
            };
            assert_eq!(revision, at);
            if let Some(expected) = [f64::MAX, f64::MIN, 2.0_f64.next_down()].get(i) {
                assert_eq!(
                    value["boundary"].as_f64().unwrap().to_bits(),
                    expected.to_bits()
                );
                assert_eq!(
                    full["boundary"].as_f64().unwrap().to_bits(),
                    expected.to_bits()
                );
                let zero: f64 = if i == 1 { -0.0 } else { 0.0 };
                assert_eq!(value["zero"].as_f64().unwrap().to_bits(), zero.to_bits());
            }
            // Value equality alone treats the two signs of zero as equal.
            assert_eq!(value.to_string(), full.to_string());
        }
        assert!(actual.next_event().await.is_none());
        assert!(expected.next_event().await.is_none());
    }

    #[tokio::test]
    async fn streams_that_cannot_reconnect_surface_gaps() {
        // The patch names a value the stream never held.
        let mut stream = canned(concat!(
            "event: snapshot\ndata: {\"revision\":1,\"history\":null,\"id\":10,\"value\":1}\n\n",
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
    fn current_snapshot_frames_require_full_metadata_and_a_value() {
        for missing in [
            r#"{"id":1,"history":null,"value":null}"#,
            r#"{"revision":1,"history":null,"value":null}"#,
            r#"{"revision":1,"id":1,"value":null}"#,
            r#"{"revision":1,"id":1,"history":null}"#,
        ] {
            assert!(decode_value(missing.as_bytes()).is_err(), "{missing}");
        }
        let null = br#"{"revision":1,"id":1,"history":null,"value":null}"#;
        assert!(matches!(
            decode_value(null),
            Ok(Wire::Snapshot(SnapshotFrame {
                history: None,
                value: serde_json::Value::Null,
                ..
            }))
        ));
    }

    #[tokio::test]
    async fn patches_inherit_the_full_snapshot_history() {
        let mut stream = canned(concat!(
            "event: snapshot\ndata: {\"revision\":1,\"id\":1,\"history\":{\"group\":\"g\",\"incarnation\":\"2\"},\"value\":0}\n\n",
            "event: patch\ndata: {\"revision\":1,\"id\":2,\"base\":1,\"history\":null,\"patch\":[{\"op\":\"replace\",\"path\":\"\",\"value\":1}]}\n\n"
        ));
        assert!(stream.next_event().await.unwrap().is_ok());
        assert!(
            matches!(stream.next_event().await, Some(Ok(WatchEvent::Snapshot { value, .. })) if value == 1)
        );
        assert_eq!(stream.history().unwrap().incarnation.0, 2);
    }

    #[tokio::test]
    async fn malformed_error_details_still_end_the_connection() {
        let mut stream = canned(
            "event: error\ndata: truncated\n\nevent: snapshot\ndata: {\"revision\":2,\"id\":2,\"history\":null,\"value\":2}\n\n",
        );
        assert!(matches!(
            stream.next_event().await,
            Some(Err(FlowerError::Decode(_)))
        ));
        assert!(stream.next_event().await.is_none());
    }

    #[test]
    fn sse_dispatches_a_first_event_with_a_split_utf8_bom() {
        let frames = parse(
            1024,
            &[
                b"\xef",
                b"\xbb",
                b"\xbfevent: snapshot\ndata: {\"revision\":1,\"id\":1,\"history\":null,\"value\":0}\n\n",
            ],
        );
        assert_eq!(frames.iter().map(revision).collect::<Vec<_>>(), vec![1]);
    }

    #[tokio::test]
    async fn envelope_depth_does_not_reduce_the_flower_value_limit() {
        let depth = flower_sdk::value::MAX_VALUE_DEPTH;
        let nested = format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
        let input = format!(
            "event: snapshot\ndata: {{\"revision\":1,\"history\":null,\"id\":1,\"value\":{nested}}}\n\nevent: patch\ndata: {{\"revision\":1,\"id\":2,\"base\":1,\"patch\":[{{\"op\":\"replace\",\"path\":\"\",\"value\":{nested}}}]}}\n\n"
        );
        let mut stream = canned(&input);
        for _ in 0..2 {
            match stream.next_event().await {
                Some(Ok(WatchEvent::Snapshot { value, .. })) => {
                    assert_eq!(value.to_string(), nested)
                }
                other => panic!("missing full-depth value: {other:?}"),
            }
        }
    }

    #[test]
    fn deep_frame_validation_counts_json_containers_outside_strings() {
        let quoted = serde_json::to_string(&r#"[[[[[[{{\"}}]]"#).unwrap();
        let data = |depth: usize| {
            format!(
                r#"{{"revision":1,"id":1,"history":null,"value":{}{quoted}{}}}"#,
                "[".repeat(depth),
                "]".repeat(depth)
            )
        };
        assert!(decode_value(data(MAX_VALUE_DEPTH).as_bytes()).is_ok());
        assert!(decode_value(data(MAX_VALUE_DEPTH + 1).as_bytes()).is_err());
        assert!(decode_value(data(MAX_VALUE_DEPTH + 4).as_bytes()).is_err());
    }

    #[test]
    fn patch_depth_includes_the_path_to_the_inserted_value() {
        let mut value = serde_json::json!({"a": null});
        let nested = (0..flower_sdk::value::MAX_VALUE_DEPTH)
            .fold(serde_json::Value::Null, |v, _| {
                serde_json::Value::Array(vec![v])
            });
        let op = PatchOperation::Replace {
            path: "/a".into(),
            value: nested,
        };
        assert!(apply_patch(&mut value, vec![op]).is_err());
    }

    #[test]
    fn sse_dispatches_crlf_framed_events() {
        let events = parse(
            1024,
            &[b"event: snapshot\r\ndata: {\"revision\":1,\"id\":1,\"history\":null,\"value\":null}\r\n\r\n:keepalive\r\n\r\nevent: snapshot\r\ndata: {\"revision\":2,\"id\":2,\"history\":null,\"value\":null}\r\n\r\n"],
        );
        assert_eq!(events.iter().map(revision).collect::<Vec<_>>(), vec![1, 2]);
    }

    #[test]
    fn sse_dispatches_lone_cr_framed_events() {
        let events = parse(
            1024,
            &[b"event: snapshot\rdata: {\"revision\":3,\"id\":3,\"history\":null,\"value\":true}\r\revent: snapshot\rdata: {\"revision\":4,\"id\":4,\"history\":null,\"value\":false}\r\r"],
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
                b"\ndata: {\"revision\":5,\"id\":5,\"history\":null,",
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
            &[b"id: 7\nretry: 10\nevent:snapshot\ndata:{\"revision\":6,\"id\":8,\"history\":null,\ndata: \"value\":[1]}\n\n"],
        );
        assert_eq!(events.len(), 1);
        assert!(matches!(
            &events[0],
            Ok(Wire::Snapshot(SnapshotFrame { revision: 6, id: 8, value, .. }))
                if *value == serde_json::json!([1])
        ));
        // Comment-only blocks and data-less events dispatch nothing.
        assert!(parse(1024, &[b": ping\n\nevent: snapshot\n\n"]).is_empty());
    }

    #[test]
    fn sse_bounds_oversized_events_and_recovers() {
        let mut parser = SseParser::new(96);
        parser.push(b"event: snapshot\ndata: ");
        for _ in 0..100 {
            parser.push(&[b'x'; 50]);
            assert!(
                parser.buffered() <= 96,
                "buffer grew to {}",
                parser.buffered()
            );
        }
        parser.push(b"\n\nevent: snapshot\ndata: {\"revision\":9,\"id\":9,\"history\":null,\"value\":0}\n\n");
        assert!(matches!(parser.pop(), Some(Err(FlowerError::Decode(_)))));
        assert_eq!(revision(&parser.pop().unwrap()), 9);
        assert!(parser.pop().is_none());
    }

    #[test]
    fn event_budget_counts_the_complete_block_up_to_the_blank_line() {
        let block =
            b"event: snapshot\ndata: {\"revision\":1,\"id\":1,\"history\":null,\"value\":0}\n\n";
        // Like the browser, count one LF for each nonempty line, excluding
        // the dispatching blank line. The limit is independent of chunking.
        let chunks: Vec<_> = block.chunks(3).collect();
        assert_eq!(revision(&parse(block.len() - 1, &chunks)[0]), 1);
        assert!(parse(block.len() - 2, &chunks)[0].is_err());
    }

    #[test]
    fn sse_discards_unterminated_trailing_event() {
        let mut parser = SseParser::new(1024);
        parser.push(
            b"event: snapshot\ndata: {\"revision\":1,\"id\":1,\"history\":null,\"value\":0}\n",
        );
        assert!(parser.pop().is_none());
    }
}
