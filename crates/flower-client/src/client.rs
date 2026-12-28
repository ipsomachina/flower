//! The native client: unary calls with retry, idempotency and
//! typed JSON helpers.
//!
//! Any cluster member serves any call: queries read as they declare,
//! and members forward writes to the leader. With
//! [`Builder::leader_routing`] the client sends writes straight to the
//! leader each reply names, saving that hop.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use flower_protocol::json::decode_record;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio_util::sync::CancellationToken;

use crate::error::FlowerError;
use crate::retry::{Retry, RetryPolicy, retry_delay};
use crate::transport::{
    Credentials, Headers, HttpTransport, Refusal, TIMEOUT_HEADER, Transport, TransportOptions,
};

/// Default per-attempt timeout.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(20);
/// Reply header naming the leader's API URL.
const LEADER_URL_HEADER: &str = "x-flower-leader-url";
/// Request header bounding a replica-local query's staleness.
const MAX_STALENESS_HEADER: &str = "x-flower-max-staleness-ms";
/// Reply header reporting a replica-local answer's staleness.
const STALENESS_HEADER: &str = "x-flower-staleness-ms";

/// How stale a replica-local answer may have been, as the serving
/// replica reported.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Staleness {
    /// At most this stale; zero when the replica proved a fresh read.
    Known(Duration),
    /// The replica did not know.
    Unknown,
}

impl Staleness {
    /// Parse the reply header.
    fn parse(value: &str) -> Option<Self> {
        if value == "unknown" {
            return Some(Staleness::Unknown);
        }
        value
            .parse()
            .ok()
            .map(|ms| Staleness::Known(Duration::from_millis(ms)))
    }
}

/// A query result: the decoded value.
#[derive(Clone, Debug)]
pub struct QueryResult<T> {
    /// Decoded value.
    pub value: T,
    /// How stale a replica-local answer may have been; `None` for
    /// linearizable answers, which are fresh.
    pub staleness: Option<Staleness>,
    /// Scope and history of the evaluated state, when supported by the peer.
    pub read_token: Option<flower_protocol::ReadToken>,
}

/// A mutation result: the decoded value plus ordering counters.
#[derive(Clone, Debug)]
pub struct MutationResult<T> {
    /// Decoded value.
    pub value: T,
    /// Committed revision.
    pub revision: u64,
    /// Applied log position (0 when served without replicating).
    pub position: u64,
    /// Whether the server answered from a stored receipt: this request ID
    /// committed earlier, and the answer is that outcome (with its
    /// revision and position), not a second run.
    pub duplicate: bool,
    /// Stable request identity, also available from prepared commands.
    pub request_id: String,
    pub read_token: Option<flower_protocol::ReadToken>,
}

/// Per-call options: retry, timeout and credential overrides, plus a
/// staleness bound for replica-local queries.
#[derive(Clone, Debug, Default)]
pub struct RequestOptions {
    /// Retry selection override.
    pub retry: Option<Retry>,
    /// Attempt timeout override.
    pub timeout: Option<Duration>,
    /// Credential override.
    pub credentials: Option<Credentials>,
    /// Most staleness a replica-local query may be answered with: a
    /// replica past it proves a fresh read first, or refuses with a
    /// retryable `stale_replica`. Whole milliseconds; ignored by
    /// linearizable queries.
    pub max_staleness: Option<Duration>,
    /// Whole-call deadline: each attempt's timeout is cut to what is
    /// left, no retry starts past it, and the server learns the time
    /// left (`x-flower-timeout-ms`). A call whose deadline has passed
    /// fails with [`FlowerError::Timeout`] without sending.
    pub deadline: Option<Instant>,
    /// Cancellation: once cancelled, the attempt in flight is dropped,
    /// no retry starts and the call fails with
    /// [`FlowerError::Cancelled`].
    pub cancel: Option<CancellationToken>,
    /// Require a result that includes this committed state.
    pub at_least: Option<flower_protocol::ReadToken>,
}

impl RequestOptions {
    /// Default options.
    pub fn new() -> Self {
        RequestOptions::default()
    }

    /// Options with the default retry policy.
    pub fn retrying() -> Self {
        RequestOptions {
            retry: Some(Retry::Default),
            ..RequestOptions::default()
        }
    }

    pub fn at_least(mut self, token: flower_protocol::ReadToken) -> Self {
        self.at_least = Some(token);
        self
    }

    /// Bound a replica-local query's staleness.
    pub fn max_staleness(mut self, bound: Duration) -> Self {
        self.max_staleness = Some(bound);
        self
    }

    /// Set retry selection.
    pub fn retry(mut self, retry: impl Into<Retry>) -> Self {
        self.retry = Some(retry.into());
        self
    }

    /// Set the attempt timeout.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Set the credential override.
    pub fn credentials(mut self, credentials: Credentials) -> Self {
        self.credentials = Some(credentials);
        self
    }

    /// Set the whole-call deadline.
    pub fn deadline(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    /// Cancel the call when `token` is cancelled.
    pub fn cancel(mut self, token: CancellationToken) -> Self {
        self.cancel = Some(token);
        self
    }
}

/// Per-mutation options: a stable request identity plus the base
/// call options. The identity and expected revision stay fixed
/// across the retry loop and are never refreshed silently.
#[derive(Clone, Debug, Default)]
pub struct MutationOptions {
    /// Stable request identity; a UUID v4 when absent.
    pub request_id: Option<String>,
    /// Revision the submission was written against.
    pub expected_revision: Option<u64>,
    /// Opaque version returned by the authorized entity query.
    pub expected_entity_version: Option<flower_protocol::EntityVersion>,
    /// Base call options.
    pub base: RequestOptions,
}

impl MutationOptions {
    /// Default options.
    pub fn new() -> Self {
        MutationOptions::default()
    }

    /// Options with the default retry policy.
    pub fn retrying() -> Self {
        MutationOptions {
            base: RequestOptions::retrying(),
            ..MutationOptions::default()
        }
    }

    /// Set retry selection.
    pub fn retry(mut self, retry: impl Into<Retry>) -> Self {
        self.base.retry = Some(retry.into());
        self
    }

    /// Set the stable request identity.
    pub fn request_id(mut self, id: impl Into<String>) -> Self {
        self.request_id = Some(id.into());
        self
    }

    /// Set the expected revision.
    pub fn expected_revision(mut self, revision: u64) -> Self {
        self.expected_revision = Some(revision);
        self
    }

    /// Protect the entity selected inside the mutation handler.
    pub fn expected_entity_version(mut self, version: flower_protocol::EntityVersion) -> Self {
        self.expected_entity_version = Some(version);
        self
    }

    /// Set the attempt timeout.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.base.timeout = Some(timeout);
        self
    }

    /// Set the credential override.
    pub fn credentials(mut self, credentials: Credentials) -> Self {
        self.base.credentials = Some(credentials);
        self
    }

    /// Set the whole-call deadline.
    pub fn deadline(mut self, deadline: Instant) -> Self {
        self.base.deadline = Some(deadline);
        self
    }

    /// Cancel the call when `token` is cancelled.
    pub fn cancel(mut self, token: CancellationToken) -> Self {
        self.base.cancel = Some(token);
        self
    }
}

pub(crate) type CallResponse = flower_protocol::CallEnvelope;

/// The `ok`/`code`/`message`/`leader` prefix every JSON envelope
/// shares: calls, queue and timer operations, admin operations and
/// error bodies. Unknown fields are ignored.
#[derive(serde::Deserialize, Clone, Debug, Default)]
pub(crate) struct Envelope {
    /// Whether the operation business-succeeded.
    pub(crate) ok: bool,
    /// Failure code.
    #[serde(default)]
    pub(crate) code: Option<String>,
    /// Failure message.
    #[serde(default)]
    pub(crate) message: Option<String>,
    /// Forward leader, on forwards.
    #[serde(default)]
    pub(crate) leader: Option<u64>,
    /// Failure details: only a call's own failure carries any.
    #[serde(default, deserialize_with = "flower_protocol::json::optional_value")]
    pub(crate) details: Option<serde_json::Value>,
}

/// HTTP verb for [`send_call`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Method {
    /// GET: the query rides the path; the body is ignored.
    Get,
    /// POST with a JSON body.
    Post,
}

// A query has no write receipt. Keep the structured problem when
// Business would reinterpret a guest code as a write refusal, or lose
// the server's explicit origin or retry advice.
fn requires_query_problem(problem: &flower_protocol::Problem) -> bool {
    problem.origin != flower_protocol::Origin::Application
        || problem.execution != flower_protocol::Execution::Decided
        || problem.retryable
        || problem.retry_after_ms.is_some()
        || flower_protocol::unresolved_outcome(&problem.code)
        || crate::error::CLEARING_REFUSALS.contains(&problem.code.as_str())
}

/// Map a non-success status outside the retry set to an error. A watch
/// can fail with a query's failure envelope before the stream opens.
fn status_error(status: u16, body: &[u8], retry_after_ms: Option<u64>) -> FlowerError {
    let problem = flower_protocol::Problem::from_body(status, body, retry_after_ms);
    if status == 422
        && !requires_query_problem(&problem)
        && let Ok(envelope) = decode_record::<Envelope>(body)
        && !envelope.ok
        && envelope.code.is_some()
        && envelope.message.is_some()
    {
        return FlowerError::Business {
            code: problem.code,
            message: problem.message,
            revision: None,
            position: None,
            receipt_recorded: false,
            details: problem.details,
        };
    }
    FlowerError::Http(Box::new(problem))
}

/// Whether a body is a call's failure envelope: `{ok: false, code, ...}`.
fn call_envelope(body: &[u8]) -> bool {
    // Leave the potentially deep application details to the call decoder.
    #[derive(serde::Deserialize)]
    struct Prefix {
        ok: bool,
        code: Option<String>,
    }
    serde_json::from_slice::<Prefix>(body).is_ok_and(|body| !body.ok && body.code.is_some())
}

// A 413 can replay a coordinator abort or, before the receipt marker,
// a guest refusal recovered by replaying the same mutation.
fn limit_replay(body: &[u8]) -> Option<CallResponse> {
    CallResponse::decode(body).ok().filter(|call| {
        !call.ok && call.duplicate && call.code.as_deref() == Some("transaction_too_large")
    })
}

/// Decode a 200 body whose envelope reports `ok`: business failures
/// surface as [`FlowerError::Business`], successes decode as `T`.
pub(crate) fn decode_ok<T: DeserializeOwned>(body: &[u8]) -> Result<T, FlowerError> {
    let envelope: Envelope =
        decode_record(body).map_err(|error| FlowerError::Decode(format!("envelope: {error}")))?;
    if !envelope.ok {
        if envelope.code.is_none() || envelope.message.is_none() {
            return Err(FlowerError::Decode(
                "failed envelope has no code or message".into(),
            ));
        }
        return Err(FlowerError::Business {
            code: envelope.code.unwrap_or_else(|| "error".to_string()),
            message: envelope.message.unwrap_or_default(),
            revision: None,
            position: None,
            receipt_recorded: false,
            details: envelope.details,
        });
    }
    decode_record(body).map_err(|error| FlowerError::Decode(format!("body: {error}")))
}

/// Return an already decoded JSON tree as-is for dynamic calls (including
/// the input to FlowerType codecs). Running Value::deserialize a second
/// time can reinterpret literal object fields as serde_json type markers.
pub(crate) fn decode_result<T: DeserializeOwned + 'static>(
    value: serde_json::Value,
) -> Result<T, FlowerError> {
    let mut result = None;
    if let Some(slot) =
        (&mut result as &mut dyn std::any::Any).downcast_mut::<Option<serde_json::Value>>()
    {
        *slot = Some(value);
        return Ok(result.expect("just set the JSON result"));
    }
    serde_json::from_value(value).map_err(|error| FlowerError::Decode(error.to_string()))
}

/// One request as the retry loop sends it.
pub(crate) struct Call<'a> {
    /// HTTP verb.
    pub(crate) method: Method,
    /// Path and query string.
    pub(crate) path: &'a str,
    /// JSON body; ignored by GET.
    pub(crate) body: &'a [u8],
    /// Extra request headers; POST only.
    pub(crate) headers: &'a [(&'static str, String)],
    /// Credentials, if any.
    pub(crate) credentials: Option<&'a Credentials>,
    /// The database the call names, which leader routing keys on: each
    /// database's owner group has a leader of its own.
    pub(crate) db: Option<&'a str>,
}

/// A successful HTTP exchange or a 422 call envelope.
pub(crate) struct Reply {
    status: u16,
    /// Transport delay, including for errors decoded from a call envelope.
    retry_after_ms: Option<u64>,
    /// Attempt count if an earlier write attempt may have committed.
    uncertain_attempts: Option<u32>,
    /// Response body.
    pub(crate) body: Vec<u8>,
    /// Response headers the transport reported.
    pub(crate) headers: Headers,
}

impl Reply {
    fn single_header(&self, key: &str) -> Result<Option<&str>, FlowerError> {
        let mut values = self
            .headers
            .iter()
            .filter(|(name, _)| name.eq_ignore_ascii_case(key));
        let first = values.next().map(|(_, value)| value.as_str());
        if values.next().is_some() {
            return Err(FlowerError::Decode(format!("duplicate {key} header")));
        }
        Ok(first)
    }

    // Queries normally send the token as a header and mutations in the
    // envelope. Both must agree before the caller can rely on either.
    fn read_token(
        &self,
        db: &str,
        body: Option<flower_protocol::ReadToken>,
        require_header: bool,
    ) -> Result<Option<flower_protocol::ReadToken>, FlowerError> {
        let token = if let Some(header) = self.single_header(flower_protocol::TOKEN_HEADER)? {
            let token = flower_protocol::ReadToken::decode(header).map_err(FlowerError::Decode)?;
            if body.as_ref().is_some_and(|other| other != &token) {
                return Err(FlowerError::Decode(
                    "conflicting read tokens in response".into(),
                ));
            }
            Some(token)
        } else if require_header {
            return Err(FlowerError::Unsupported(
                "peer did not acknowledge a causal read".into(),
            ));
        } else {
            body
        };
        if token.as_ref().is_some_and(|token| token.database != db) {
            return Err(FlowerError::Decode(
                "peer returned a read token for another database".into(),
            ));
        }
        Ok(token)
    }
}

// A retry can fail authorization before the peer even looks up the
// original write. Only a recorded refusal can settle that delivery.
fn retry_refusal(error: FlowerError, uncertain_attempts: Option<u32>) -> FlowerError {
    use flower_protocol::Execution;
    if let Some(attempts) = uncertain_attempts
        && (error.execution() == Execution::NotStarted
            || (error.execution() == Execution::Decided && error.unrecorded_refusal()))
    {
        return FlowerError::RetryFailed {
            last: Box::new(error),
            attempts,
            reason: crate::error::RetryStop::Refused,
            execution: Execution::Unknown,
        };
    }
    error
}

/// Where each database's leader serves its API, as the last reply for it
/// named it, for routing writes there: a database's leader is the leader
/// of the group that owns it, which differs between partitions.
pub(crate) struct LeaderRouting {
    options: TransportOptions,
    leaders: Mutex<Leaders>,
}

/// Known leaders by database (`None` for calls naming none), the
/// transports to them by URL, the last one learned, and the URL last
/// forgotten with when: replies naming it are not followed again for
/// [`FORGOTTEN_LEADER`].
#[derive(Default)]
struct Leaders {
    by_db: HashMap<Option<String>, String>,
    transports: HashMap<String, Arc<dyn Transport>>,
    last: Option<String>,
    forgotten: Option<(String, Instant)>,
}

/// How long a leader URL that failed is not routed to again, though
/// replies name it: other members go on naming a dead leader until
/// they notice its silence, and dialing a dead host can take seconds.
const FORGOTTEN_LEADER: Duration = Duration::from_secs(1);

/// The longest a routed attempt waits to connect to the leader: a dead
/// leader's host may never answer (and a refused dial takes seconds on
/// some systems), while the main URL forwards to whichever leader
/// there is. A live one connects within a round trip or a TLS handshake.
const ROUTED_CONNECT_TIMEOUT: Duration = Duration::from_millis(500);

impl LeaderRouting {
    fn new(options: TransportOptions) -> Self {
        LeaderRouting {
            options,
            leaders: Mutex::new(Leaders::default()),
        }
    }

    /// The URL of `db`'s leader and a transport to it, if known.
    fn current(&self, db: Option<&str>) -> Option<(String, Arc<dyn Transport>)> {
        let leaders = self.leaders.lock().unwrap_or_else(PoisonError::into_inner);
        let url = leaders.by_db.get(&db.map(str::to_string))?;
        let transport = leaders.transports.get(url)?;
        Some((url.clone(), transport.clone()))
    }

    /// The leader learned last, for any database.
    fn last(&self) -> Option<String> {
        self.leaders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .last
            .clone()
    }

    /// Follow the leader a reply for `db` named, if it named an HTTP
    /// URL that did not just fail. The transport to it shares the main
    /// transport's settings (protocol, pools, extra roots) but connects
    /// within [`ROUTED_CONNECT_TIMEOUT`], and every database it leads
    /// shares the transport.
    fn learn(&self, db: Option<&str>, headers: &Headers) {
        let Some((_, url)) = headers.iter().find(|(name, _)| name == LEADER_URL_HEADER) else {
            return;
        };
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            return;
        }
        let mut leaders = self.leaders.lock().unwrap_or_else(PoisonError::into_inner);
        if leaders
            .forgotten
            .as_ref()
            .is_some_and(|(failed, at)| failed == url && at.elapsed() < FORGOTTEN_LEADER)
        {
            return;
        }
        if !leaders.transports.contains_key(url) {
            let options = self.options.clone();
            let connect = options.connect_timeout.min(ROUTED_CONNECT_TIMEOUT);
            let Ok(transport) =
                HttpTransport::with_options(url.clone(), options.connect_timeout(connect))
            else {
                return;
            };
            leaders.transports.insert(url.clone(), Arc::new(transport));
        }
        leaders.by_db.insert(db.map(str::to_string), url.clone());
        leaders.last = Some(url.clone());
    }

    /// Stop routing to `url`: it stopped leading or answering. Writes of
    /// every database it led go through the main URL until a reply
    /// names another leader, or this one again after
    /// [`FORGOTTEN_LEADER`].
    fn forget(&self, url: &str) {
        let mut leaders = self.leaders.lock().unwrap_or_else(PoisonError::into_inner);
        leaders.by_db.retain(|_, known| known != url);
        leaders.transports.remove(url);
        if leaders.last.as_deref() == Some(url) {
            leaders.last = None;
        }
        leaders.forgotten = Some((url.to_string(), Instant::now()));
    }
}

/// What bounds one call's retry loop besides its policy.
pub(crate) struct Bounds<'a> {
    /// Timeout of each attempt, before the deadline cuts it.
    pub(crate) attempt_timeout: Duration,
    /// Whole-call deadline, if any.
    pub(crate) deadline: Option<Instant>,
    /// Caller cancellation, if any.
    pub(crate) cancel: Option<&'a CancellationToken>,
    /// Counts replies refusing a request for load, if given.
    pub(crate) overloads: Option<&'a AtomicU64>,
}

pub(crate) fn timeout_header(timeout: Duration) -> (&'static str, String) {
    let milliseconds = timeout.as_millis().clamp(1, u128::from(u64::MAX));
    (TIMEOUT_HEADER, milliseconds.to_string())
}

// A plain forward carries a leader ID. If the peer or a proxy adds
// retry constraints, keep the full problem so both retry loops see them.
fn forward_error(leader: Option<u64>, body: &[u8], retry_after_ms: Option<u64>) -> FlowerError {
    let problem = flower_protocol::Problem::from_body(503, body, retry_after_ms);
    if !problem.retryable
        || problem.origin == flower_protocol::Origin::Authorization
        || problem.retry_after_ms.is_some()
    {
        FlowerError::Http(Box::new(problem))
    } else {
        FlowerError::Forward { leader }
    }
}

fn interrupted_problem(refusal: Refusal) -> flower_protocol::Problem {
    flower_protocol::Problem::from_body(
        refusal.status,
        b"HTTP refusal body interrupted",
        refusal.retry_after_ms,
    )
}

// A broken body cannot make a terminal status retryable, shorten the
// requested wait or charge a 429 to the ordinary retry budget. Otherwise
// keep the original timeout or transport error.
fn interrupted_refusal(refusal: Refusal) -> Option<Box<flower_protocol::Problem>> {
    let problem = interrupted_problem(refusal);
    (!problem.retryable || refusal.retry_after_ms.is_some() || refusal.status == 429)
        .then(|| Box::new(problem))
}

/// If the runtime resumes with both the timer and the response ready,
/// enforce the deadline before consuming late headers or body bytes.
pub(crate) async fn before_timeout<T>(
    timeout: Duration,
    future: impl Future<Output = T>,
) -> Result<T, FlowerError> {
    if timeout.is_zero() {
        return Err(FlowerError::Timeout);
    }
    tokio::select! {
        biased;
        () = tokio::time::sleep(timeout) => Err(FlowerError::Timeout),
        output = future => Ok(output),
    }
}

/// Open a watch or sync stream under one deadline, including any refusal
/// body. A dropped watch poll can resume after the headers have arrived.
pub(crate) async fn open_stream(
    request: impl Future<Output = Result<crate::transport::StreamResponse, FlowerError>>,
    timeout: Duration,
    watch_event_limit: Option<usize>,
    interrupted: &mut Option<Refusal>,
) -> Result<crate::transport::ByteStream, FlowerError> {
    // A dropped poll left no transport error to drive reconnect policy.
    // Even a retryable status without a delay must spend a reconnect.
    if let Some(refusal) = interrupted.take() {
        return Err(FlowerError::Http(Box::new(interrupted_problem(refusal))));
    }
    let result = before_timeout(timeout, async {
        let response = request.await?;
        if response.status != 200 {
            *interrupted = Some(Refusal {
                status: response.status,
                retry_after_ms: response.retry_after_ms,
            });
        }
        stream_body(response, watch_event_limit).await
    })
    .await
    .flatten();
    let refusal = interrupted.take();
    if matches!(
        result,
        Err(FlowerError::Timeout | FlowerError::Transport(_))
    ) && let Some(problem) = refusal.and_then(interrupted_refusal)
    {
        return Err(FlowerError::Http(problem));
    }
    result
}

async fn stream_body(
    response: crate::transport::StreamResponse,
    watch_event_limit: Option<usize>,
) -> Result<crate::transport::ByteStream, FlowerError> {
    let mut stream = response.body;
    if response.status == 200 {
        return Ok(stream);
    }
    // A watch can return a declared failure before sending its first
    // event. Allow the same payload budget for a 422 call envelope.
    // Keep sync and proxy errors small and never parse a truncated reply.
    const MAX_ERROR_BODY: usize = 512 << 10;
    let too_large = |limit: usize| {
        status_error(
            response.status,
            format!("HTTP error body exceeds {} KiB", limit >> 10).as_bytes(),
            response.retry_after_ms,
        )
    };
    let mut limit = MAX_ERROR_BODY;
    let mut candidate = watch_event_limit.filter(|_| response.status == 422);
    let mut body = Vec::new();
    while let Some(chunk) = crate::transport::next_chunk(&mut stream).await {
        let chunk = chunk?;
        if let Some(max) = candidate
            && let Some(byte) = chunk.iter().find(|byte| !byte.is_ascii_whitespace())
        {
            if *byte == b'{' {
                limit = max.max(limit);
            }
            candidate = None;
        }
        if chunk.len() > limit - body.len() {
            return Err(too_large(limit));
        }
        body.extend_from_slice(&chunk);
    }
    if body.len() > MAX_ERROR_BODY && !call_envelope(&body) {
        return Err(too_large(MAX_ERROR_BODY));
    }
    if response.status == 503
        && let Ok(envelope) = decode_record::<Envelope>(&body)
        && envelope.code.as_deref() == Some("forward")
    {
        return Err(forward_error(
            envelope.leader,
            &body,
            response.retry_after_ms,
        ));
    }
    Err(status_error(
        response.status,
        &body,
        response.retry_after_ms,
    ))
}

/// Resolve `future` unless `cancel` fires first.
async fn cancellable<T>(
    cancel: Option<&CancellationToken>,
    future: impl Future<Output = T>,
) -> Result<T, FlowerError> {
    match cancel {
        None => Ok(future.await),
        Some(cancel) => tokio::select! {
            biased;
            () = cancel.cancelled() => Err(FlowerError::Cancelled),
            output = future => Ok(output),
        },
    }
}

/// The one retry loop behind every unary call. Each attempt runs
/// under the attempt timeout, cut to what is left of the call's
/// deadline, and tells the server that time (`x-flower-timeout-ms`).
/// Transport failures, timeouts and overload statuses (429, 502, 504
/// and non-forward 503) retry with backoff while the policy allows,
/// waiting at least what `Retry-After` asks plus up to half again.
/// Refusals for load (429, 503 `overloaded`) never ran the request:
/// with `through_overload` they do not count against the attempts and
/// retry until the policy's `until` or its overload budget. Every 200
/// returns its body for the caller to decode, so business failures,
/// including deterministic ones such as `stale_revision`, never retry;
/// forwards, auth refusals and other statuses fail at once. The
/// request body stays fixed across attempts. Cancellation drops the
/// attempt in flight or the wait and fails with
/// [`FlowerError::Cancelled`].
///
/// With `routing`, every reply naming the leader's URL updates it, and
/// each attempt of a write (any POST but a query) goes there while it
/// is known. An attempt the leader failed to take (a transport failure,
/// a timeout, 502, 504, a 503 other than overload, or a forward: it
/// stopped leading) forgets it, and the next attempt goes through the
/// main URL, whose member forwards to whichever member leads.
pub(crate) async fn send_call(
    main: &dyn Transport,
    routing: Option<&LeaderRouting>,
    call: &Call<'_>,
    policy: Option<&RetryPolicy>,
    bounds: &Bounds<'_>,
) -> Result<Reply, FlowerError> {
    let attempts = policy.map(|policy| policy.attempts.max(1)).unwrap_or(1);
    let write = call.method == Method::Post && call.path != "/v1/query";
    let track_outcome = matches!(
        call.path,
        "/v1/mutate" | flower_protocol::ENTITY_MUTATION_PATH | "/v1/transaction"
    );
    // Tokio's clock, so paused-time tests see the budget pass.
    let deadline = bounds.deadline.map(tokio::time::Instant::from_std);
    let started = tokio::time::Instant::now();
    // `attempt` grows the backoff with every retry; `failed` is what the
    // attempt cap counts: refusals for load do not when the policy goes
    // on through them.
    let (mut attempt, mut failed) = (0u32, 0u32);
    let mut last = None;
    let mut uncertain = false;
    let mut fallback = false;
    loop {
        if bounds.cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(FlowerError::Cancelled);
        }
        let mut timeout = bounds.attempt_timeout;
        if let Some(deadline) = deadline {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                return Err(last.unwrap_or(FlowerError::Timeout));
            }
            timeout = timeout.min(left);
        }
        let mut headers = call.headers.to_vec();
        headers.push(timeout_header(timeout));
        // A failing route, or a concurrent request, can advertise another
        // leader while we're retrying. Give the main member one attempt
        // to forward the write before using any new route.
        let routed = routing
            .filter(|_| write && !fallback)
            .and_then(|routing| routing.current(call.db));
        let transport = routed
            .as_ref()
            .map_or(main, |(_, transport)| transport.as_ref());
        let mut refusal = None;
        let request = transport.unary_with_headers(
            call.path,
            (call.method == Method::Post).then_some(call.body),
            call.credentials,
            &headers,
            &mut refusal,
        );
        let outcome = cancellable(bounds.cancel, before_timeout(timeout, request))
            .await?
            .flatten();
        if let Ok((response, headers)) = &outcome
            && !crate::transport::is_discovery_reply(call.path, response.status)
        {
            crate::transport::check_protocol(headers, flower_protocol::VERSION)?;
            if let Some(routing) = routing {
                routing.learn(call.db, headers);
            }
        }
        let uncertain_attempts = (uncertain && track_outcome).then_some(attempt + 1);
        let (error, misrouted, overloaded) = match outcome {
            Err(error) if error.retryable() => {
                if let Some(mut problem) = refusal.and_then(interrupted_refusal) {
                    // A missing body cannot prove a write's outcome. In
                    // particular, a 413 might be a replayed decision.
                    if track_outcome {
                        problem.execution = flower_protocol::Execution::Unknown;
                    }
                    let overloaded = problem.status == 429;
                    let misrouted = problem.retryable && !overloaded;
                    (FlowerError::Http(problem), misrouted, overloaded)
                } else {
                    (error, true, false)
                }
            }
            Err(error) => return Err(retry_refusal(error, uncertain_attempts)),
            Ok((response, headers)) => match response.status {
                // A call's own failure is an answer too: its envelope
                // says `ok: false`, and decoding it makes it a business
                // failure, never retried. A 422 that is no envelope
                // (a proxy's, a framework's) is the server's failure.
                status
                    if status == 200
                        || (status == 422 && call_envelope(&response.body))
                        || (status == 413
                            && call.path == "/v1/mutate"
                            && limit_replay(&response.body).is_some()) =>
                {
                    return Ok(Reply {
                        status,
                        retry_after_ms: response.retry_after_ms,
                        uncertain_attempts,
                        body: response.body,
                        headers,
                    });
                }
                429 | 502 | 504 => {
                    let problem = flower_protocol::Problem::from_body(
                        response.status,
                        &response.body,
                        response.retry_after_ms,
                    );
                    if call.path == flower_protocol::ENTITY_MUTATION_PATH && !problem.retryable {
                        return Err(retry_refusal(
                            FlowerError::Http(Box::new(problem)),
                            uncertain_attempts,
                        ));
                    }
                    (
                        FlowerError::Http(Box::new(problem)),
                        response.status != 429,
                        response.status == 429,
                    )
                }
                503 => {
                    // Forwards name a leader and never retry on one
                    // URL; other 503s (quorum, overload) retry.
                    let envelope: Envelope = decode_record(&response.body).unwrap_or_default();
                    if envelope.code.as_deref() == Some("forward") {
                        let forward =
                            forward_error(envelope.leader, &response.body, response.retry_after_ms);
                        if routed.is_none() {
                            return Err(retry_refusal(forward, uncertain_attempts));
                        }
                        // The routed leader stopped leading: the next
                        // attempt goes through the main URL.
                        (forward, true, false)
                    } else {
                        let overloaded = envelope.code.as_deref() == Some("overloaded");
                        // The refusal says why (`KEYS_LOCKED`, say): the
                        // error ending the retries keeps it.
                        let problem = flower_protocol::Problem::from_body(
                            503,
                            &response.body,
                            response.retry_after_ms,
                        );
                        (
                            FlowerError::Http(Box::new(problem)),
                            !overloaded,
                            overloaded,
                        )
                    }
                }
                413 if call.path == "/v1/transaction" && replayed_size_abort(&response.body)? => {
                    // The coordinator already decided this transaction. Keep the
                    // HTTP size error, including its details, on a replay.
                    let mut problem = flower_protocol::Problem::from_body(
                        413,
                        &response.body,
                        response.retry_after_ms,
                    );
                    problem.execution = flower_protocol::Execution::Decided;
                    return Err(FlowerError::Http(Box::new(problem)));
                }
                status => {
                    return Err(retry_refusal(
                        status_error(status, &response.body, response.retry_after_ms),
                        uncertain_attempts,
                    ));
                }
            },
        };
        if overloaded && let Some(overloads) = bounds.overloads {
            overloads.fetch_add(1, Ordering::Relaxed);
        }
        // Even when this call must stop, the next write should go
        // through the main URL instead of the failed leader.
        if let (Some(routing), Some((url, _)), true) = (routing, &routed, misrouted) {
            routing.forget(url);
        }
        // A structured problem may override the status's default retry
        // advice, even when a proxy omitted the Retry-After header.
        if !error.is_transient() {
            return Err(retry_refusal(error, uncertain_attempts));
        }
        uncertain |= error.execution() == flower_protocol::Execution::Unknown;
        let Some(policy) = policy else {
            return Err(error);
        };
        let through = overloaded && policy.through_overload;
        if !through {
            failed += 1;
        }
        if failed >= attempts {
            let execution = if uncertain {
                flower_protocol::Execution::Unknown
            } else {
                error.execution()
            };
            return Err(FlowerError::RetryFailed {
                last: Box::new(error),
                attempts: attempt + 1,
                reason: crate::error::RetryStop::Attempts,
                execution,
            });
        }
        // Fall back to the main URL without ordinary backoff. A leader
        // can still ask us to wait, e.g. while a partition is moving.
        fallback = routed.is_some() && misrouted;
        let retry_after_ms = error.problem().and_then(|problem| problem.retry_after_ms);
        let delay = if fallback && retry_after_ms.unwrap_or(0) == 0 {
            Duration::ZERO
        } else {
            retry_delay(policy, attempt, retry_after_ms)
        };
        // Compare durations. A peer can ask for more milliseconds than
        // the platform can add to an Instant.
        let stop_reason = |wait| {
            let now = tokio::time::Instant::now();
            let remaining = |until: tokio::time::Instant| until.saturating_duration_since(now);
            if deadline.is_some_and(|end| remaining(end) <= wait)
                || policy
                    .until
                    .is_some_and(|end| remaining(end.into()) <= wait)
            {
                Some(crate::error::RetryStop::Deadline)
            } else if through
                && policy.until.is_none()
                && policy.overload_budget.saturating_sub(now - started) <= wait
            {
                Some(crate::error::RetryStop::OverloadBudget)
            } else {
                None
            }
        };
        let mut stop = stop_reason(delay);
        if stop.is_none() {
            cancellable(bounds.cancel, tokio::time::sleep(delay)).await?;
            // A busy runtime can wake us well after the scheduled retry.
            stop = stop_reason(Duration::ZERO);
        }
        if let Some(reason) = stop {
            let execution = if uncertain {
                flower_protocol::Execution::Unknown
            } else {
                error.execution()
            };
            return Err(FlowerError::RetryFailed {
                last: Box::new(error),
                attempts: attempt + 1,
                reason,
                execution,
            });
        }
        last = Some(retry_refusal(error, uncertain_attempts));
        attempt += 1;
    }
}

/// The native client over any transport.
#[derive(Clone)]
pub struct FlowerClient {
    pub(crate) transport: Arc<dyn Transport>,
    pub(crate) credentials: Option<Credentials>,
    pub(crate) retry: Retry,
    pub(crate) timeout: Duration,
    pub(crate) max_watch_event_bytes: usize,
    /// Leader routing, when enabled.
    pub(crate) routing: Option<Arc<LeaderRouting>>,
    /// Replies refusing this client's calls for load, shared by clones.
    pub(crate) overloads: Arc<AtomicU64>,
}

/// Client builder.
pub struct Builder {
    base_url: Option<String>,
    transport: Option<Arc<dyn Transport>>,
    transport_options: TransportOptions,
    credentials: Option<Credentials>,
    retry: Retry,
    timeout: Duration,
    max_watch_event_bytes: usize,
    leader_routing: bool,
}

impl FlowerClient {
    /// Build a client for a base URL (scheme plus authority).
    pub fn builder(base_url: impl Into<String>) -> Builder {
        Builder {
            base_url: Some(base_url.into()),
            transport: None,
            transport_options: TransportOptions::default(),
            credentials: None,
            retry: Retry::Off,
            timeout: DEFAULT_TIMEOUT,
            max_watch_event_bytes: crate::watch::DEFAULT_MAX_WATCH_EVENT_BYTES,
            leader_routing: false,
        }
    }

    /// How many replies so far refused this client's calls (or its
    /// clones') for load (429, or 503 `overloaded`), retried attempts
    /// included. Workers hold back while it grows.
    pub fn overloads(&self) -> u64 {
        self.overloads.load(Ordering::Relaxed)
    }

    /// With leader routing, where the last reply said the leader's API
    /// serves; writes go there while it answers.
    pub fn leader(&self) -> Option<String> {
        self.routing.as_ref().and_then(|routing| routing.last())
    }

    /// Dynamic-JSON query. A replica-local query's answer reports how
    /// stale it may have been; `options.max_staleness` bounds it.
    pub async fn query_value(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &serde_json::Value,
        options: &RequestOptions,
    ) -> Result<QueryResult<serde_json::Value>, FlowerError> {
        let body = serde_json::to_value(flower_protocol::request::QueryRequest::new(
            db,
            module,
            name,
            args.clone(),
        ))
        .map_err(|e| FlowerError::Decode(e.to_string()))?;
        let mut headers: Vec<(&'static str, String)> = options
            .max_staleness
            .map(|bound| (MAX_STALENESS_HEADER, bound.as_millis().to_string()))
            .into_iter()
            .collect();
        let bound = if let Some(token) = &options.at_least {
            if token.database != db {
                return Err(FlowerError::Decode(
                    "read token belongs to another database".into(),
                ));
            }
            let header = token.encode().map_err(FlowerError::Decode)?;
            headers.push((flower_protocol::AT_LEAST_HEADER, header.clone()));
            Some((token, header))
        } else {
            None
        };
        let reply = self
            .send_with(Method::Post, "/v1/query", Some(&body), &headers, options)
            .await?;
        let response = decode_call(&reply, CallKind::Query)?;
        response.validate(false).map_err(FlowerError::Decode)?;
        let mut staleness = reply
            .headers
            .iter()
            .find(|(name, _)| name == STALENESS_HEADER)
            .and_then(|(_, value)| Staleness::parse(value));
        let fresh = reply.headers.iter().any(|(name, value)| {
            name == flower_protocol::CONSISTENCY_HEADER && value == "linearizable"
        });
        if staleness.is_none() && !fresh {
            staleness = Some(Staleness::Unknown);
        }
        let read_token = reply.read_token(db, response.read_token, bound.is_some())?;
        if let Some((minimum, header)) = bound {
            if reply.single_header(flower_protocol::AT_LEAST_HEADER)? != Some(header.as_str()) {
                return Err(FlowerError::Unsupported(
                    "peer did not acknowledge the requested causal bound".into(),
                ));
            }
            let observed = read_token.as_ref().expect("required for a bounded read");
            if observed.revision < minimum.revision
                || (observed.group == minimum.group && observed.position < minimum.position)
            {
                return Err(FlowerError::Decode(
                    "peer violated causal read bound".into(),
                ));
            }
        }
        Ok(QueryResult {
            value: response.value.expect("validated value"),
            staleness,
            read_token,
        })
    }

    /// Dynamic-JSON mutation.
    pub async fn mutate_value(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &serde_json::Value,
        options: &MutationOptions,
    ) -> Result<MutationResult<serde_json::Value>, FlowerError> {
        self.mutate_intent(db, module, name, args, options, false)
            .await
    }

    pub(crate) async fn mutate_intent(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &serde_json::Value,
        options: &MutationOptions,
        previously_uncertain: bool,
    ) -> Result<MutationResult<serde_json::Value>, FlowerError> {
        crate::options::require_command_options(&options.base)?;
        let request_id = options
            .request_id
            .clone()
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let call = flower_protocol::request::QueryRequest::new(db, module, name, args.clone());
        let idempotency_key = Some(request_id.clone());
        let (path, body) = if let Some(version) = &options.expected_entity_version {
            if options.expected_revision.is_some() {
                return Err(FlowerError::IncompatiblePreconditions);
            }
            if !version.is_valid() {
                return Err(FlowerError::Unsupported(
                    "entity version must be 1 to 256 UTF-8 bytes".into(),
                ));
            }
            (
                flower_protocol::ENTITY_MUTATION_PATH,
                serde_json::to_value(flower_protocol::request::EntityMutationRequest {
                    call,
                    idempotency_key,
                    expected_entity_version: version.clone(),
                }),
            )
        } else {
            (
                "/v1/mutate",
                serde_json::to_value(flower_protocol::request::MutationRequest {
                    call,
                    idempotency_key,
                    expected_revision: options.expected_revision,
                }),
            )
        };
        let body = body.map_err(|why| FlowerError::Decode(why.to_string()))?;
        let reply = self
            .send_with(Method::Post, path, Some(&body), &[], &options.base)
            .await
            .map_err(|error| {
                preserve_entity_uncertainty(
                    error,
                    previously_uncertain && options.expected_entity_version.is_some(),
                )
            })?;
        let response = if options.expected_entity_version.is_some() {
            decode_call(&reply, CallKind::Entity(db, previously_uncertain))?
        } else {
            let response = decode_call(&reply, CallKind::Mutation(db))?;
            response.validate(true).map_err(FlowerError::Decode)?;
            response
        };
        Ok(MutationResult {
            value: response.value.expect("validated value"),
            revision: response.revision.unwrap_or(0),
            position: response.position.unwrap_or(0),
            duplicate: response.duplicate,
            request_id,
            read_token: response.read_token,
        })
    }

    /// Typed query over serde data.
    ///
    /// A `serde_json::Value` result preserves literal keys. Other result
    /// types use their own `Deserialize` implementation. For a nested
    /// `serde_json::Value` field, use `#[serde(deserialize_with = "flower_protocol::json::literal_value")]`
    /// to preserve keys that serde_json treats as type markers.
    pub async fn query<A: Serialize + ?Sized, T: DeserializeOwned + 'static>(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &A,
        options: &RequestOptions,
    ) -> Result<QueryResult<T>, FlowerError> {
        let args =
            serde_json::to_value(args).map_err(|error| FlowerError::Decode(error.to_string()))?;
        let result = self.query_value(db, module, name, &args, options).await?;
        let value = decode_result(result.value)?;
        Ok(QueryResult {
            value,
            staleness: result.staleness,
            read_token: result.read_token,
        })
    }

    /// Typed mutation over serde data. The same [literal JSON field
    /// handling](Self::query) applies to the result.
    pub async fn mutate<A: Serialize + ?Sized, T: DeserializeOwned + 'static>(
        &self,
        db: &str,
        module: &str,
        name: &str,
        args: &A,
        options: &MutationOptions,
    ) -> Result<MutationResult<T>, FlowerError> {
        let args =
            serde_json::to_value(args).map_err(|error| FlowerError::Decode(error.to_string()))?;
        let result = self.mutate_value(db, module, name, &args, options).await?;
        let value = decode_result(result.value)?;
        Ok(MutationResult {
            value,
            revision: result.revision,
            position: result.position,
            duplicate: result.duplicate,
            request_id: result.request_id,
            read_token: result.read_token,
        })
    }

    /// Resolve the per-attempt limit before delivery. A zero limit can
    /// never dispatch, so retrying it would only spend time in backoff.
    /// Typed writes run this check while execution is still NotStarted.
    pub(crate) fn delivery_timeout(
        &self,
        options: &RequestOptions,
    ) -> Result<Duration, FlowerError> {
        if options
            .cancel
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            return Err(FlowerError::Cancelled);
        }
        let retry = options.retry.as_ref().unwrap_or(&self.retry);
        let timeout = options
            .timeout
            .or_else(|| retry.attempt_timeout())
            .unwrap_or(self.timeout);
        if timeout.is_zero()
            || options.deadline.is_some_and(|end| {
                tokio::time::Instant::from_std(end) <= tokio::time::Instant::now()
            })
        {
            return Err(FlowerError::Timeout);
        }
        Ok(timeout)
    }

    /// Run one request through [`send_call`] with this client's resolved
    /// retry policy, attempt timeout and credentials.
    pub(crate) async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<&serde_json::Value>,
        options: &RequestOptions,
    ) -> Result<Vec<u8>, FlowerError> {
        self.send_with(method, path, body, &[], options)
            .await
            .map(|reply| reply.body)
    }

    /// [`FlowerClient::send`] with extra request headers, returning the
    /// reply's headers too. Writes go to the leader when routing by
    /// leader (see [`send_call`]).
    pub(crate) async fn send_with(
        &self,
        method: Method,
        path: &str,
        body: Option<&serde_json::Value>,
        headers: &[(&'static str, String)],
        options: &RequestOptions,
    ) -> Result<Reply, FlowerError> {
        let policy = options.retry.as_ref().unwrap_or(&self.retry).policy();
        let timeout = self.delivery_timeout(options)?;
        let credentials = options.credentials.as_ref().or(self.credentials.as_ref());
        let bytes = match body {
            Some(body) => {
                serde_json::to_vec(body).map_err(|error| FlowerError::Decode(error.to_string()))?
            }
            None => Vec::new(),
        };
        // The database the call names, or a transaction's first step's:
        // its owner group's leader is where its writes go.
        let db = body.and_then(|body| {
            body.get("db")
                .or_else(|| body.get("steps")?.get(0)?.get("db"))?
                .as_str()
        });
        let call = Call {
            method,
            path,
            body: &bytes,
            headers,
            credentials,
            db,
        };
        let bounds = Bounds {
            attempt_timeout: timeout,
            deadline: options.deadline,
            cancel: options.cancel.as_ref(),
            overloads: Some(&self.overloads),
        };
        send_call(
            self.transport.as_ref(),
            self.routing.as_deref(),
            &call,
            policy.as_ref(),
            &bounds,
        )
        .await
    }

    /// POST a call through the retry loop and decode its envelope:
    /// business failures surface as [`FlowerError::Business`].
    pub(crate) async fn execute(
        &self,
        path: &str,
        body: &serde_json::Value,
        options: &RequestOptions,
    ) -> Result<CallResponse, FlowerError> {
        let reply = self
            .send_with(Method::Post, path, Some(body), &[], options)
            .await?;
        let kind = if path == "/v1/transaction" {
            CallKind::Transaction
        } else {
            CallKind::Other
        };
        decode_call(&reply, kind)
    }
}

#[derive(Clone, Copy)]
enum CallKind<'a> {
    Mutation(&'a str),
    Entity(&'a str, bool),
    Transaction,
    Query,
    Other,
}

fn replayed_size_abort(body: &[u8]) -> Result<bool, FlowerError> {
    let Some(call) = limit_replay(body) else {
        return Ok(false);
    };
    recorded_refusal(413, body, &call, CallKind::Transaction)
}

/// Decode a call envelope and classify the operation's failure.
fn preserve_entity_uncertainty(mut error: FlowerError, uncertain: bool) -> FlowerError {
    if uncertain {
        // Admission and authorization describe this delivery, not a prior attempt.
        match &mut error {
            FlowerError::Http(problem) => problem.execution = flower_protocol::Execution::Unknown,
            FlowerError::RetryFailed { execution, .. } => {
                *execution = flower_protocol::Execution::Unknown
            }
            _ => {}
        }
    }
    error
}

fn decode_call(reply: &Reply, kind: CallKind<'_>) -> Result<CallResponse, FlowerError> {
    let mut call = CallResponse::decode(&reply.body)
        .map_err(|error| FlowerError::Decode(format!("call envelope: {error}")))?;
    // Both successes and recorded refusals can settle a durable command.
    // A replay can carry a receipt from the previous group, so Flower
    // may omit its position fence. The revision still names the write.
    if let CallKind::Mutation(db) | CallKind::Entity(db, _) = kind {
        call.read_token = reply.read_token(db, call.read_token, false)?;
        if let Some(token) = &call.read_token
            && (Some(token.revision.0) != call.revision
                || (Some(token.position.0) != call.position
                    && !(call.duplicate && token.position.0 == 0)))
        {
            return Err(FlowerError::Decode(
                "read token disagrees with mutation receipt".into(),
            ));
        }
    }
    let guarded = matches!(kind, CallKind::Entity(..));
    let stale = guarded && !call.ok && call.code.as_deref() == Some("stale_entity");
    if guarded
        && (call.ok
            || stale
            || call.duplicate
            || call.receipt_recorded
            || call.revision.is_some()
            || call.position.is_some())
    {
        call.validate_entity().map_err(FlowerError::Decode)?;
    }
    let duplicate = call.duplicate;
    let result = if call.ok {
        Ok(call)
    } else if stale {
        if reply.status != 422 {
            return Err(FlowerError::Decode(
                "invalid entity conflict response".into(),
            ));
        }
        let receipt_recorded = recorded_refusal(reply.status, &reply.body, &call, kind)?;
        Err(FlowerError::EntityConflict { receipt_recorded })
    } else {
        let query = matches!(kind, CallKind::Query);
        let receipt_recorded = recorded_refusal(reply.status, &reply.body, &call, kind)?;
        if query && reply.status == 422 {
            let problem = flower_protocol::Problem::from_body(
                reply.status,
                &reply.body,
                reply.retry_after_ms,
            );
            if requires_query_problem(&problem) {
                return Err(FlowerError::Http(Box::new(problem)));
            }
        }
        let error = FlowerError::Business {
            code: call.code.unwrap_or_else(|| "business".to_string()),
            message: call.message.unwrap_or_default(),
            revision: call.revision,
            position: call.position,
            receipt_recorded,
            details: call.details,
        };
        Err(error)
    };
    let CallKind::Entity(_, previously_uncertain) = kind else {
        return result.map_err(|error| retry_refusal(error, reply.uncertain_attempts));
    };
    if (reply.uncertain_attempts.is_some() || previously_uncertain)
        && let Err(
            error @ (FlowerError::Business {
                receipt_recorded, ..
            }
            | FlowerError::EntityConflict { receipt_recorded }),
        ) = &result
        && !(duplicate && *receipt_recorded)
        && (*receipt_recorded
            || !error
                .code()
                .is_some_and(flower_protocol::unresolved_outcome))
    {
        if error.is_transient() {
            // Admission may clear while the original receipt is still recoverable.
            let mut advice = flower_protocol::Problem::from_body(reply.status, &reply.body, None);
            advice.execution = flower_protocol::Execution::Unknown;
            advice.retryable = true;
            return Err(FlowerError::Http(Box::new(advice)));
        }
        // Fresh guest refusals can share codes with retention admission failures.
        return Err(FlowerError::UnconfirmedEntitySave);
    }
    result
}

// Before the receipt marker, two guest codes could be reported as
// not_started even when a duplicate proved the original mutation ran.
fn recorded_refusal(
    status: u16,
    body: &[u8],
    call: &CallResponse,
    kind: CallKind<'_>,
) -> Result<bool, FlowerError> {
    use flower_protocol::{Execution, Origin};
    // A precondition refusal can report just the current revision. A
    // replayed coordinator abort needs both coordinates (both can be
    // zero) and a duplicate flag. The receipt marker is mutation-only.
    let entity_conflict =
        matches!(kind, CallKind::Entity(..)) && call.code.as_deref() == Some("stale_entity");
    let mutation = matches!(kind, CallKind::Mutation(_) | CallKind::Entity(..));
    let replay = (mutation || matches!(kind, CallKind::Transaction)) && call.duplicate;
    if !entity_conflict {
        call.validate(call.receipt_recorded || replay)
            .map_err(FlowerError::Decode)?;
    }
    let invalid = || FlowerError::Decode("contradictory recorded refusal".into());
    if (call.receipt_recorded && !mutation) || (status == 413 && (call.receipt_recorded || !replay))
    {
        return Err(invalid());
    }
    if !call.receipt_recorded && !replay && !entity_conflict {
        return Ok(false);
    }
    let body = flower_protocol::json::parse_wire_json(body)
        .map_err(|error| FlowerError::Decode(format!("recorded refusal: {error}")))?;
    if entity_conflict
        && body.as_object().is_none_or(|fields| {
            fields.keys().any(|key| {
                !matches!(
                    key.as_str(),
                    "ok" | "code" | "message" | "duplicate" | "receipt_recorded" | "problem"
                )
            })
        })
    {
        return Err(invalid());
    }
    if let Some(value) = body.get("problem") {
        let p: flower_protocol::Problem =
            serde_json::from_value(value.clone()).map_err(|_| invalid())?;
        let old_mapping = !call.receipt_recorded
            && p.execution == Execution::NotStarted
            && matches!(
                (p.status, p.code.as_str(), p.origin),
                (422, "overloaded", Origin::Admission)
                    | (413, "transaction_too_large", Origin::Protocol)
            );
        if (entity_conflict
            && (p.retryable
                || value.as_object().is_none_or(|fields| {
                    fields.keys().any(|key| {
                        !matches!(
                            key.as_str(),
                            "status" | "code" | "message" | "origin" | "execution" | "retryable"
                        )
                    })
                })))
            || p.status != status
            || Some(&p.code) != call.code.as_ref()
            || Some(&p.message) != call.message.as_ref()
            || !(old_mapping
                || (p.origin == Origin::Application && p.execution == Execution::Decided))
        {
            return Err(invalid());
        }
    }
    Ok(call.receipt_recorded || replay)
}

/// A server's status.
#[derive(serde::Deserialize, Clone, Debug)]
pub struct ServerStatus {
    /// Node ID.
    pub id: u64,
    /// Server state name.
    pub state: String,
    /// Current leader, if known.
    pub leader: Option<u64>,
    /// Current term.
    pub term: u64,
    /// Last appended log index.
    pub last_log: Option<u64>,
    /// Last applied log index.
    pub last_applied: Option<u64>,
}

/// A deployment's outcome.
#[derive(Clone, Debug)]
pub struct DeployOutcome {
    /// Current database revision.
    pub revision: u64,
    /// Applied log position.
    pub position: u64,
}

/// A triggered backup's outcome.
#[derive(serde::Deserialize, Clone, Debug)]
pub struct BackupOutcome {
    /// Opaque backup ID.
    pub backup_id: String,
    /// Database views uploaded.
    pub objects: usize,
    /// Group applied index covered.
    pub covered_index: u64,
}

impl FlowerClient {
    /// Deploy a module through consensus (admin credentials).
    /// Single attempt by default; redelivery is idempotent by
    /// identity, so retries are safe to enable.
    pub async fn deploy(
        &self,
        db: &str,
        module: &str,
        identity: Option<[u8; 32]>,
        wasm: &[u8],
        manifest: &serde_json::Value,
        options: &RequestOptions,
    ) -> Result<DeployOutcome, FlowerError> {
        use base64::Engine;
        let identity = identity.map(|bytes| {
            bytes
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        });
        let body = serde_json::json!({
            "db": db,
            "module": module,
            "identity": identity,
            "wasm_b64": base64::prelude::BASE64_STANDARD.encode(wasm),
            "manifest": manifest,
        });
        let response = self.execute("/v1/deploy", &body, options).await?;
        response.validate(true).map_err(FlowerError::Decode)?;
        Ok(DeployOutcome {
            revision: response.revision.unwrap_or(0),
            position: response.position.unwrap_or(0),
        })
    }

    /// Report server status.
    pub async fn status(&self, options: &RequestOptions) -> Result<ServerStatus, FlowerError> {
        self.get_json("/v1/status", options).await
    }

    /// Change cluster membership (admin credentials): member IDs
    /// with dial addresses (empty for in-process).
    pub async fn membership(
        &self,
        members: &std::collections::BTreeMap<u64, String>,
        retain: bool,
        options: &RequestOptions,
    ) -> Result<(), FlowerError> {
        let members: Vec<String> = members
            .iter()
            .map(|(id, addr)| {
                if addr.is_empty() {
                    id.to_string()
                } else {
                    format!("{id}={addr}")
                }
            })
            .collect();
        let body = serde_json::json!({"members": members, "retain": retain});
        self.execute("/v1/admin/membership", &body, options).await?;
        Ok(())
    }

    /// Trigger a full backup (admin credentials). The summary rides
    /// the top level of the `ok` envelope.
    pub async fn backup(&self, options: &RequestOptions) -> Result<BackupOutcome, FlowerError> {
        let body = self
            .send(
                Method::Post,
                "/v1/admin/backup",
                Some(&serde_json::json!({})),
                options,
            )
            .await?;
        decode_ok(&body)
    }

    /// GET through the retry loop, decoding JSON.
    async fn get_json<T: DeserializeOwned>(
        &self,
        path: &str,
        options: &RequestOptions,
    ) -> Result<T, FlowerError> {
        let body = self.send(Method::Get, path, None, options).await?;
        serde_json::from_slice(&body).map_err(|error| FlowerError::Decode(error.to_string()))
    }
}

impl Builder {
    /// Set client credentials.
    pub fn credentials(mut self, credentials: Credentials) -> Self {
        self.credentials = Some(credentials);
        self
    }

    /// Set retry selection.
    pub fn retry(mut self, retry: impl Into<Retry>) -> Self {
        self.retry = retry.into();
        self
    }

    /// Set the default attempt timeout.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Limit bytes buffered per watch event, including after reconnects.
    /// Defaults to 16 MiB. Zero fails construction. A larger event yields
    /// one [`FlowerError::Decode`] and the stream skips it.
    pub fn max_watch_event_bytes(mut self, bytes: usize) -> Self {
        self.max_watch_event_bytes = bytes;
        self
    }

    /// Use a custom transport instead of HTTP.
    pub fn transport(mut self, transport: Arc<dyn Transport>) -> Self {
        self.transport = Some(transport);
        self
    }

    /// Set the HTTP transport's options: protocol (HTTP/1.1 or h2c over
    /// plain TCP; HTTPS negotiates h2 by ALPN), connection pools, extra
    /// CA roots. Ignored with a custom transport.
    pub fn transport_options(mut self, options: TransportOptions) -> Self {
        self.transport_options = options;
        self
    }

    /// Trust the PEM roots in this file for HTTPS, besides the
    /// platform's.
    pub fn ca_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.transport_options.ca_files.push(path.into());
        self
    }

    /// Send writes (every POST but queries) straight to the leader:
    /// each reply names the leader's advertised API URL
    /// (`x-flower-leader-url`), and later writes go there instead of
    /// through the main URL's member, which would forward them. A write
    /// the leader fails to take (it stopped answering or leading) falls
    /// back to the main URL on its next attempt. Reads keep the main
    /// URL. The client must reach the leader's advertised URL; HTTP
    /// clients only, as a custom transport has no URL to route by. Off
    /// by default.
    pub fn leader_routing(mut self, on: bool) -> Self {
        self.leader_routing = on;
        self
    }

    /// Build the client.
    pub fn build(self) -> Result<FlowerClient, FlowerError> {
        if self.max_watch_event_bytes == 0 {
            return Err(FlowerError::Unsupported(
                "max_watch_event_bytes must be positive".into(),
            ));
        }
        let routable = self.transport.is_none();
        let transport = match (self.transport, self.base_url) {
            (Some(transport), _) => transport,
            (None, Some(url)) => Arc::new(HttpTransport::with_options(
                url,
                self.transport_options.clone(),
            )?),
            (None, None) => {
                return Err(FlowerError::Transport("no URL or transport".to_string()));
            }
        };
        let routing = (self.leader_routing && routable)
            .then(|| Arc::new(LeaderRouting::new(self.transport_options)));
        Ok(FlowerClient {
            transport,
            credentials: self.credentials,
            retry: self.retry,
            timeout: self.timeout,
            max_watch_event_bytes: self.max_watch_event_bytes,
            routing,
            overloads: Arc::new(AtomicU64::new(0)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{MockReply, MockTransport};
    use serde_json::json;

    fn routed_client(main: &Arc<MockTransport>, leader: &Arc<MockTransport>) -> FlowerClient {
        let routing = Arc::new(LeaderRouting::new(TransportOptions::default()));
        {
            let mut leaders = routing.leaders.lock().unwrap();
            leaders.by_db.insert(Some("db".into()), "leader".into());
            leaders.transports.insert("leader".into(), leader.clone());
        }
        let mut client = main.client();
        client.routing = Some(routing);
        client
    }

    #[tokio::test(start_paused = true)]
    async fn a_nonretryable_gateway_failure_invalidates_the_route_for_later_writes() {
        for (status, code) in [
            (502, "gateway"),
            (503, "gateway"),
            (503, "forward"),
            (504, "gateway"),
        ] {
            let leader = MockTransport::scripted([MockReply::json(
                status,
                &json!({
                    "ok": false, "code": code, "message": "failed",
                    "problem": {
                        "status": status, "code": code, "message": "failed",
                        "origin": "host", "execution": "unknown", "retryable": false
                    }
                }),
            )]);
            let main = MockTransport::scripted([MockReply::ok(json!(1))]);
            let client = routed_client(&main, &leader);
            let options = MutationOptions::new().retry(Retry::Default);
            let error = client
                .mutate_value("db", "app", "put", &json!({}), &options)
                .await
                .unwrap_err();
            assert_eq!(error.problem().unwrap().status, status);
            assert!(main.requests().is_empty());
            client
                .mutate_value("db", "app", "put", &json!({}), &MutationOptions::new())
                .await
                .unwrap();
            assert_eq!(leader.requests().len(), 1);
            assert_eq!(main.requests().len(), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_route_cannot_redirect_its_own_fallback_away_from_the_main_url() {
        let successor = "http://127.0.0.1:12";
        let leader = MockTransport::scripted([
            MockReply::forward(Some(2)).with_header(LEADER_URL_HEADER, successor)
        ]);
        let stale = MockTransport::scripted([MockReply::error(502, "gateway", "no response")]);
        let main = MockTransport::scripted([MockReply::ok(json!(1))]);
        let client = routed_client(&main, &leader);
        // A leader change can name a different URL whose API the client
        // cannot reach directly. The main member can still forward there.
        client
            .routing
            .as_ref()
            .unwrap()
            .leaders
            .lock()
            .unwrap()
            .transports
            .insert(successor.into(), stale.clone());
        let options = MutationOptions::new().retry(RetryPolicy::default().attempts(2));
        client
            .mutate_value("db", "app", "put", &json!({}), &options)
            .await
            .unwrap();
        assert!(stale.requests().is_empty());
        assert_eq!(main.requests().len(), 1);
        assert_eq!(main.requests()[0].body, leader.requests()[0].body);
    }

    #[tokio::test(start_paused = true)]
    async fn a_forward_from_a_cached_leader_cannot_bypass_retry_after() {
        let mut reply = MockReply::forward(Some(2));
        reply.retry_after_ms = Some(5_000);
        let leader = MockTransport::scripted([reply]);
        let main = MockTransport::scripted([MockReply::ok(json!(1))]);
        let client = routed_client(&main, &leader);
        let start = tokio::time::Instant::now();
        let options =
            MutationOptions::retrying().deadline((start + Duration::from_secs(2)).into_std());
        let error = client
            .mutate_value("db", "app", "put", &json!({}), &options)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            FlowerError::RetryFailed {
                reason: crate::error::RetryStop::Deadline,
                ..
            }
        ));
        assert!(main.requests().is_empty());
        assert_eq!(leader.requests().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn routed_retries_respect_the_leaders_retry_hint_and_call_deadline() {
        for (retry, header_ms, fallback) in [
            (Retry::Default, None, true),
            (Retry::Default, Some(2_000), false),
            (Retry::Off, None, false),
        ] {
            let mut reply = MockReply::json(
                503,
                &json!({
                    "ok": false, "code": "partition_moving", "message": "retry shortly",
                    "retry_after_ms": 1000
                }),
            );
            reply.retry_after_ms = header_ms;
            let leader = MockTransport::scripted([reply]);
            let main = MockTransport::scripted([MockReply::ok(json!(1))]);
            let client = routed_client(&main, &leader);
            let start = tokio::time::Instant::now();
            let options = MutationOptions::new()
                .retry(retry)
                .deadline((start + Duration::from_secs(2)).into_std());
            let result = client
                .mutate_value("db", "app", "put", &json!({}), &options)
                .await;
            assert_eq!(leader.requests().len(), 1);
            if fallback {
                result.unwrap();
                assert!(start.elapsed() >= Duration::from_secs(1));
                assert_eq!(main.requests()[0].body, leader.requests()[0].body);
            } else {
                assert_eq!(result.unwrap_err().code(), Some("partition_moving"));
                assert!(main.requests().is_empty());
            }
        }
    }

    fn named(url: &str) -> Headers {
        vec![(LEADER_URL_HEADER.to_string(), url.to_string())]
    }

    #[test]
    fn leader_routing_keeps_a_leader_per_database() {
        let routing = LeaderRouting::new(TransportOptions::default());
        routing.learn(Some("acme"), &named("http://127.0.0.1:1"));
        routing.learn(Some("plain"), &named("http://127.0.0.1:2"));
        routing.learn(Some("other"), &named("http://127.0.0.1:1"));
        // Each database's writes go to the leader of its own group.
        assert_eq!(
            routing.current(Some("acme")).map(|(url, _)| url).as_deref(),
            Some("http://127.0.0.1:1")
        );
        assert_eq!(
            routing
                .current(Some("plain"))
                .map(|(url, _)| url)
                .as_deref(),
            Some("http://127.0.0.1:2")
        );
        assert!(routing.current(Some("unknown")).is_none());
        assert_eq!(routing.last().as_deref(), Some("http://127.0.0.1:1"));
        // A leader that stopped answering is forgotten for every database
        // it led, and only those.
        routing.forget("http://127.0.0.1:1");
        assert!(routing.current(Some("acme")).is_none());
        assert!(routing.current(Some("other")).is_none());
        assert!(routing.current(Some("plain")).is_some());
    }
}
