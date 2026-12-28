//! Watch hub: shared query evaluation fanned out to SSE subscribers.
//!
//! Each distinct query (database, module, name, canonical arguments and
//! the principal it runs as) evaluates once per change
//! that can affect it; every subscriber on that key shares the
//! evaluation. Every member serves watches: the first snapshot reads the
//! way the query declares, and later refreshes take one fresh-read
//! barrier for the whole batch of affected entries (the leader's lease
//! or a quorum round, or a follower's read fence) and then run in
//! parallel on the engine reader, each under a refresh admission permit,
//! off the async workers, without the engine lock and without holding
//! the entry table.
//!
//! Wakes follow what each result observed. An evaluation carries the
//! certificate of its reads (see [`flower_engine::certificate`]): the
//! records, collection scans and index ranges it read, derived reads
//! expanded into theirs, plus whether it polled the clock or declared
//! when its result changes. A commit notice wakes an entry only when the
//! engine's change journal shows a commit since its evaluation touching
//! that certificate, when the database's code changed, or when the
//! journal cannot tell (a gap such as a snapshot install, or changes
//! that aged out); entries on unrelated rows cost one journal check and
//! no evaluation. A result that declared `changes_at` refreshes when the
//! clock reaches that instant, and one that polled the clock (`now`)
//! every [`POLL_INTERVAL`]. Subscribers' access decisions carry their
//! own certificates: a commit touching what a decision read
//! reauthorizes the entry's subscribers without evaluating, and a
//! decision that declared an instant is rechecked then.
//!
//! Access is decided per subscriber, never shared: subscribers with the
//! same principal share an evaluation, but each one's own credentials are
//! presented again before every delivery. A refresh pins one read view,
//! reauthorizes each subscriber on it (alias resolution and the module's
//! authorization hook, as for any call), then evaluates the query on the
//! same view, so every delivered snapshot is authorized at exactly the
//! revision it shows. A subscriber the hook now denies (a revoked session,
//! an expired token, a removed alias) gets an error event and its stream
//! ends; one whose principal changed (refreshed claims, another tenant)
//! ends with `watch_scope_changed` so it reconnects into the right entry.
//! For revocations nothing records, such as a token expiring without a
//! declared instant, every subscriber is also reauthorized each
//! [`REAUTHORIZE_INTERVAL`], which bounds how long such a stream outlives
//! its credentials.
//!
//! When a re-evaluation renders different bytes (even at the same revision), the
//! hub sends it to each subscriber authorized at that revision; one that
//! joined during the refresh, and so was authorized earlier, is held back
//! and caught up by another round. Publications never go backwards in
//! revision. Every published value carries an identity; a subscriber
//! that asked for deltas and holds the value the refresh diffed against
//! receives an RFC 6902 patch naming the identity it applies to
//! (`base`) instead of the whole value, whenever the patch is smaller.
//! Slow subscribers hold bounded queues: a full queue drops the
//! subscriber, whose client reconnects for a fresh snapshot.
//!
//! A subscription's later rounds run on this member's clock and without
//! the subscribing request's deadline: a gateway's pinned `timestamp_ms`
//! would freeze a clock-reading query and every token's expiry, and a
//! request's `x-flower-timeout-ms` bounds that request, not the stream
//! (nor the other subscribers sharing its entry). Arguments and
//! credentials are held once, shared by every round. [`WatchLimits`]
//! sizes the queues and bounds the bytes held across the member's hubs.
//! A subscription past that budget is refused as an overload, to retry
//! once watches end.
//!
//! When a refresh fails (this member could not prove a fresh read, or
//! the query itself now fails), the hub sends each affected subscriber
//! an error event and ends its stream: the client reconnects instead of
//! keeping a stale value alive on keepalives. Between commits, every
//! second, the hub also refreshes the entries whose query declares a
//! staleness bound this member is past: a member cut off from its
//! leader hears no commits, and those watches end there instead.
//! Stopping the hub ends every stream the same way.

pub(crate) mod error;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use crate::api::pagination::{Window, bounded_options, window_bytes};
use axum::body::Bytes;
use flower_cluster::admission::{Class, input_bytes};
use flower_cluster::exec::now_ms;
use flower_cluster::node::{Node, NodeError};
use flower_cluster::read::{ReadOptions, ReadPlan};
use flower_cluster::telemetry::{self, Class as _, Delivery, OTEL_TARGET, Observer};
use flower_engine::auth::Authorized;
use flower_engine::certificate::{Anchor, Certificate, Validity};
use flower_engine::descriptors::ReadConsistency;
use flower_engine::engine::{CallOptions, EngineReader, ReadView};
use flower_engine::json::render;
use flower_engine::query_cache::CodeVersion;
use flower_protocol::Origin;
use flower_sdk::{Failure, Principal, Value};
use opentelemetry::trace::SpanContext;
use tokio::sync::{Mutex, Notify, mpsc, oneshot, watch};
use tracing::Instrument;

/// Default number of pending events per subscriber.
pub const DEFAULT_QUEUE_EVENTS: usize = 32;
/// Check staleness bounds and release disconnected subscribers' input
/// charges between commits, in step with the overload retry interval.
const BOUND_CHECK_INTERVAL: Duration = Duration::from_secs(1);
/// Default bound on how long a watch outlives credentials that stop
/// being accepted without any commit, such as an expiring token.
pub const REAUTHORIZE_INTERVAL: Duration = Duration::from_secs(30);
/// Default refresh period of results that polled the clock.
pub const POLL_INTERVAL: Duration = Duration::from_millis(250);
/// Failure code ending a watch whose subscriber now runs as another
/// principal.
pub const SCOPE_CHANGED: &str = "watch_scope_changed";
/// A fresh read may grant the same principal a deliverable page again.
pub(crate) const PAGE_RESYNC: &str = "page_resync";

/// Default bound on the arguments and credentials every subscriber
/// holds together, in bytes: 64 MiB.
pub const DEFAULT_MAX_RETAINED_BYTES: usize = 64 * 1024 * 1024;

/// What a subscriber costs the bound beyond its arguments and
/// credentials, so empty ones are bounded too.
const SUBSCRIBER_BYTES: usize = 512;

/// Per-subscriber queue depth and a member's budget for watch inputs.
/// Clone this for each group's hub to share the same byte budget.
#[derive(Clone, Debug)]
pub struct WatchLimits {
    queue_events: usize,
    budget: Arc<WatchBudget>,
}

#[derive(Debug)]
struct WatchBudget {
    limit: AtomicUsize,
    retained: AtomicUsize,
}

impl Default for WatchLimits {
    fn default() -> Self {
        Self::new(DEFAULT_QUEUE_EVENTS, DEFAULT_MAX_RETAINED_BYTES)
            .expect("valid default watch limits")
    }
}

impl WatchLimits {
    /// Validate the queue capacity before opening any streams.
    pub fn new(queue_events: usize, max_retained_bytes: usize) -> Result<Self, String> {
        let max_events = tokio::sync::Semaphore::MAX_PERMITS;
        if !(1..=max_events).contains(&queue_events) {
            return Err(format!(
                "--watch-queue-events must be between 1 and {max_events}"
            ));
        }
        if max_retained_bytes == 0 {
            return Err("--watch-retained-bytes must be positive".to_string());
        }
        Ok(Self {
            queue_events,
            budget: Arc::new(WatchBudget {
                limit: AtomicUsize::new(max_retained_bytes),
                retained: AtomicUsize::new(0),
            }),
        })
    }

    /// Pending events each subscriber can hold before the next send drops it.
    pub fn queue_events(&self) -> usize {
        self.queue_events
    }

    /// Total bytes available for watch inputs across the member's hubs.
    pub fn max_retained_bytes(&self) -> usize {
        self.budget.limit.load(Ordering::Relaxed)
    }

    /// Bytes currently charged for watch inputs, including subscriptions opening.
    pub fn retained_bytes(&self) -> usize {
        self.budget.retained.load(Ordering::Relaxed)
    }

    /// Reserve one subscriber's inputs until it leaves the hub.
    fn charge(&self, bytes: usize) -> Result<Charge, NodeError> {
        let bytes = bytes.saturating_add(SUBSCRIBER_BYTES);
        self.budget
            .retained
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |held| {
                held.checked_add(bytes)
                    .filter(|next| *next <= self.max_retained_bytes())
            })
            .map_err(|held| NodeError::Overloaded {
                message: format!(
                    "watches hold {held} of the member's {} bytes of arguments and credentials",
                    self.max_retained_bytes()
                ),
                retry_after_ms: BOUND_CHECK_INTERVAL.as_millis() as u64,
            })?;
        Ok(Charge {
            budget: self.budget.clone(),
            bytes,
        })
    }
}

/// Map an engine failure into a node failure.
fn engine_error(error: flower_engine::error::Error) -> NodeError {
    NodeError::Failure {
        code: "engine".to_string(),
        message: error.to_string(),
    }
}

/// Map a host failure into a node failure, keeping its code and, for a
/// call's own failure, its details.
fn failed(failure: Failure) -> NodeError {
    NodeError::failure(failure)
}

/// A hub publication: the rendered value at a revision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HubEvent {
    /// A page contraction ends this stream after the transport takes the model.
    clamped: bool,
    /// Database revision at evaluation.
    pub revision: u64,
    /// Database history on the authorized view. Zero denotes an uninitialized history.
    pub(crate) incarnation: u64,
    /// Rendered JSON value bytes.
    pub value: Bytes,
    /// The value's identity on the stream that carries it: a later
    /// delta names the identity it applies to.
    pub id: u64,
    /// The clock shared by the evaluation and its access decisions.
    evaluated_ms: u64,
}

/// A change from the value a stream holds to a newer one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HubDelta {
    /// Database revision of the newer value.
    pub revision: u64,
    /// The newer value's identity.
    pub id: u64,
    /// The identity of the value the patch applies to: the last one the
    /// stream carried.
    pub base: u64,
    /// RFC 6902 operations, as a JSON array.
    pub patch: Arc<str>,
}

/// One message on a subscriber's stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HubMessage {
    /// A changed value, whole.
    Snapshot(HubEvent),
    /// A changed value, as a patch to the previous one.
    Delta(HubDelta),
    /// The watch ended; the stream closes after this.
    Error {
        /// Origin status, preserved even for payload-free application failures.
        status: u16,
        /// A paged call can distinguish host refusals from application failures
        /// even when both use the same HTTP status and code.
        origin: Option<Origin>,
        /// Failure code (`forward`, `quorum`, `unauthorized`, an engine
        /// code, ...).
        code: String,
        /// Human-readable message.
        message: String,
        /// A call's own failure's details, rendered as JSON.
        details: Option<String>,
        /// Minimum delay before reconnecting after an admission refusal.
        retry_after_ms: Option<u64>,
    },
}

impl HubMessage {
    /// The terminal message for a failed refresh.
    fn from_error(error: &NodeError) -> Self {
        Self::from_error_bounded(error, error::SSE_LIMIT)
    }

    pub(crate) fn from_error_bounded(error: &NodeError, limit: usize) -> Self {
        Self::problem(error, limit, false)
    }

    pub(crate) fn problem(error: &NodeError, limit: usize, page: bool) -> Self {
        let leader_message;
        let (code, message): (&str, &str) = match error {
            NodeError::Forward { leader } => {
                leader_message = format!("leadership moved; leader is {leader:?}");
                ("forward", &leader_message)
            }
            NodeError::Failure { code, message } | NodeError::Call { code, message, .. } => {
                (code, message)
            }
            NodeError::Fatal(message) => ("fatal", message),
            NodeError::Overloaded { message, .. } => ("overloaded", message),
        };
        // A guest can reuse a reserved code. Apply the same distinction
        // between guest payloads and host refusals as the unary routes.
        let application = crate::api::application_failure(error);
        let status = if application.is_some() {
            422
        } else if matches!(
            error,
            NodeError::Forward { .. } | NodeError::Overloaded { .. }
        ) {
            503
        } else {
            crate::groups::placement_status(code)
                .map(|status| status.as_u16())
                .unwrap_or_else(|| crate::api::status_of(code))
        };
        let origin = if application.is_some() {
            Some(Origin::Application)
        } else if page && matches!(status, 401 | 403) {
            Some(Origin::Authorization)
        } else if page && status == 422 {
            Some(Origin::Host)
        } else {
            None
        };
        let details = application
            .and_then(|failure| failure.details)
            .and_then(|value| error::details(&value, limit));
        let (code, message) = error::metadata(code, message, limit);
        HubMessage::Error {
            retry_after_ms: match error {
                NodeError::Overloaded { retry_after_ms, .. } => Some(*retry_after_ms),
                _ => None,
            },
            origin,
            status,
            code: code.to_owned(),
            message: message.to_owned(),
            details,
        }
    }

    /// Rechecking access can fail because the hook could not run. Only
    /// revocation (including a removed alias) should clear the caller's cache.
    fn authorization_error(failure: &Failure, limit: usize, page: bool) -> Self {
        let (code, message) = error::metadata(&failure.code, &failure.message, limit);
        let status = if failure.code == flower_sdk::error::codes::UNKNOWN_METHOD {
            403
        } else {
            crate::api::status_of(&failure.code)
        };
        HubMessage::Error {
            retry_after_ms: None,
            // Evaluation limits from the hook are host failures. A denied
            // decision is already normalized to an authorization status.
            origin: (page && status == 422).then_some(Origin::Host),
            status,
            code: code.to_owned(),
            message: message.to_owned(),
            details: None,
        }
    }

    fn shutdown() -> Self {
        HubMessage::Error {
            retry_after_ms: None,
            origin: None,
            status: 503,
            code: "shutdown".to_string(),
            message: "server shutting down".to_string(),
            details: None,
        }
    }

    /// The terminal message for a subscriber now running as someone else.
    fn scope_changed() -> Self {
        HubMessage::Error {
            origin: None,
            status: 503,
            code: SCOPE_CHANGED.to_string(),
            message: "the watch's principal changed; reconnect for a fresh snapshot".to_string(),
            details: None,
            retry_after_ms: None,
        }
    }
}

/// Canonical bytes of a principal, empty when anonymous.
pub(crate) fn principal_bytes(principal: Option<&Principal>) -> Result<Vec<u8>, NodeError> {
    let Some(principal) = principal else {
        return Ok(Vec::new());
    };
    let mut fields = std::collections::BTreeMap::new();
    fields.insert(
        "subject".to_string(),
        Value::String(principal.subject.clone()),
    );
    if let Some(tenant) = &principal.tenant {
        fields.insert("tenant".to_string(), Value::String(tenant.clone()));
    }
    let mut key = render(&Value::Object(fields)).map_err(engine_error)?;
    // Claims have their own guest depth budget. A zero byte separates
    // their canonical text from the identity as JSON always escapes it.
    if let Some(claims) = &principal.claims {
        key.push(0);
        key.extend(render(claims).map_err(engine_error)?);
    }
    Ok(key)
}

/// A shareable query identity: subscribers share one evaluation only
/// when everything the evaluation depends on matches, the whole
/// principal the call runs as (subject, tenant and claims) included.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct QueryKey {
    window: Option<Window>,
    page_binding: Option<[u8; 32]>,
    /// Database name.
    db: Vec<u8>,
    /// Module name.
    module: String,
    /// Method name and whether it is an external alias.
    name: String,
    /// Canonical argument bytes, shared with pending refreshes.
    args: Arc<[u8]>,
    /// Canonical bytes of the principal the call runs as, empty when
    /// anonymous.
    principal: Arc<[u8]>,
    external: bool,
}

#[cfg(test)]
impl QueryKey {
    /// Key a subscription by everything its evaluation depends on.
    fn new(
        db: &[u8],
        module: &str,
        name: &str,
        args: &Value,
        external: bool,
        principal: Option<&Principal>,
    ) -> Result<Self, NodeError> {
        Ok(QueryKey {
            window: None,
            page_binding: None,
            db: db.to_vec(),
            module: module.to_string(),
            name: name.to_string(),
            external,
            args: render(args).map_err(engine_error)?.into(),
            principal: principal_bytes(principal)?.into(),
        })
    }
}

/// What one evaluation needs, cloned out of the entry table.
#[derive(Clone)]
struct Spec {
    db: Vec<u8>,
    module: String,
    name: String,
    /// Shared by every round, never copied.
    args: Arc<Value>,
    /// The evaluation's options: standing (no request deadline, the
    /// member's clock). Each subscriber owns its authorization inputs.
    options: CallOptions,
}

/// What an evaluation or an access decision observed, and where.
#[derive(Clone, Debug)]
struct Observed {
    /// An explicit grant deadline can coexist with a clock-polled certificate.
    grant_until_ms: Option<u64>,
    certificate: Arc<Certificate>,
    /// Keep the snapshot revision even when the journal cannot anchor it.
    /// Otherwise a disabled journal would keep scheduling the same catch-up.
    revision: u64,
    chain: Option<u64>,
    /// The code it ran.
    code: CodeVersion,
    /// The clock it read.
    evaluated_ms: u64,
    /// The key catalog's mark before its snapshot.
    keys: u64,
}

impl Observed {
    /// What a view's evaluation of `db` at `timestamp_ms` observed.
    fn on(
        view: &ReadView,
        db: &[u8],
        certificate: Arc<Certificate>,
        timestamp_ms: u64,
        grant_until_ms: Option<u64>,
    ) -> Result<Self, NodeError> {
        let anchor = view.anchor(db).map_err(failed)?;
        Ok(Observed {
            grant_until_ms,
            certificate,
            revision: match anchor {
                Some(anchor) => anchor.revision,
                None => view.revision(db).map_err(failed)?,
            },
            chain: anchor.map(|anchor| anchor.chain),
            code: view.code_version(db),
            evaluated_ms: timestamp_ms,
            keys: view.key_mark(),
        })
    }

    /// Whether commits to `db` through `revision`, now running `code`,
    /// may have changed it. When they cannot, it moves forward to
    /// `revision`, so the next check looks at newer commits only.
    fn stale(
        &mut self,
        reader: &EngineReader,
        db: &[u8],
        code: &CodeVersion,
        revision: u64,
    ) -> bool {
        if self.code != *code {
            return true;
        }
        if self.certificate.is_empty() || self.revision >= revision {
            return false;
        }
        let Some(chain) = self.chain else {
            return true;
        };
        let anchor = Anchor {
            chain,
            revision: self.revision,
        };
        if !reader.unchanged(db, anchor, revision, &self.certificate) {
            return true;
        }
        self.revision = revision;
        false
    }

    /// The wall-clock instant (milliseconds) its result may change
    /// without commits: a declared instant, or the next poll when
    /// `poll` is given and it polled.
    fn due_ms(&self, poll: Option<Duration>) -> Option<u64> {
        let due = match self.certificate.validity() {
            Validity::Stable => None,
            Validity::Until(at) => Some(at),
            Validity::Polled => {
                poll.map(|poll| self.evaluated_ms.saturating_add(poll.as_millis() as u64))
            }
        };
        due.into_iter().chain(self.grant_until_ms).min()
    }
}

/// One subscriber's stream and the access it presents.
struct Subscriber {
    /// Stable within the hub, so a refresh finds it again.
    id: u64,
    tx: mpsc::Sender<HubMessage>,
    terminal: Option<oneshot::Sender<HubMessage>>,
    /// Latest validity of this subscriber's grant, also checked at transport handoff.
    grant_until: Option<Arc<AtomicU64>>,
    /// Credentials and asserted principal, presented on every
    /// reauthorization: standing options, shared by every round.
    options: Arc<CallOptions>,
    /// Revision its access was last decided at.
    authorized_at: u64,
    authorized_incarnation: u64,
    /// What its latest access decision read.
    access: Observed,
    /// The value it holds, under the hub's identity for it.
    last: Arc<HubEvent>,
    /// The identity its stream last carried for that value.
    delivered: u64,
    /// Whether it takes deltas.
    deltas: bool,
    /// Its `/v1/watch` request's trace context, when telemetry is on:
    /// write-woken deliveries of a sampled one are its children.
    trace: Option<SpanContext>,
    /// Its share of the hub's bound, given back when it goes.
    _charge: Arc<Charge>,
}

impl Subscriber {
    fn end(&mut self, message: HubMessage) {
        if let Some(terminal) = self.terminal.take() {
            let _ = terminal.send(message);
        } else {
            let _ = self.tx.try_send(message);
        }
    }
}

/// Retire the page's registration when the transport releases its stream.
struct PageRegistration {
    entries: Weak<Mutex<HashMap<QueryKey, Entry>>>,
    key: QueryKey,
    subscriber: u64,
}

impl Drop for PageRegistration {
    fn drop(&mut self) {
        // If a round holds this lock it can observe the closed receiver itself.
        // The idle sweep also reclaims disconnected entries.
        if let Some(entries) = self.entries.upgrade()
            && let Ok(mut entries) = entries.try_lock()
            && let Some(entry) = entries.get_mut(&self.key)
        {
            if let Ok(i) = entry
                .subscribers
                .binary_search_by_key(&self.subscriber, |s| s.id)
            {
                entry.subscribers.remove(i);
            }
            if entry.subscribers.is_empty() {
                entries.remove(&self.key);
            }
        }
    }
}

/// Keep the output budget charged until the HTTP body releases its queued pages.
/// The hub can drop a slow sender or send a terminal error before that happens.
pub(crate) struct DeliveryStream {
    registration: Option<PageRegistration>,
    receiver: mpsc::Receiver<HubMessage>,
    terminal: Option<oneshot::Receiver<HubMessage>>,
    grant_until: Option<Arc<AtomicU64>>,
    first: Option<HubMessage>,
    _charge: Option<Arc<Charge>>,
}

impl DeliveryStream {
    fn end(&mut self) {
        self.first = None;
        self.terminal = None;
        self.receiver.close();
        while self.receiver.try_recv().is_ok() {}
        self.registration.take();
    }

    fn grant_expired(&self) -> bool {
        self.grant_until.as_ref().is_some_and(|until| {
            let at = until.load(Ordering::Acquire);
            at != u64::MAX && now_ms() >= at
        })
    }

    fn renew_grant() -> HubMessage {
        HubMessage::Error {
            retry_after_ms: None,
            origin: None,
            status: 503,
            code: PAGE_RESYNC.into(),
            message: "page authorization is due for renewal; reopen the page".into(),
            details: None,
        }
    }

    pub(crate) fn with_initial(mut self, event: HubEvent) -> Self {
        self.first = Some(HubMessage::Snapshot(event));
        self
    }
}

impl futures_util::Stream for DeliveryStream {
    type Item = HubMessage;
    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if let Some(terminal) = self.terminal.as_mut()
            && let std::task::Poll::Ready(signal) = std::pin::Pin::new(terminal).poll(cx)
        {
            self.terminal = None;
            if let Ok(error) = signal {
                // A page whose revocation or loss of authority is already known
                // must not flush older frames still waiting in this process.
                let error = if self.grant_expired()
                    && matches!(error, HubMessage::Error { status: 422, .. })
                {
                    Self::renew_grant()
                } else {
                    error
                };
                self.end();
                return std::task::Poll::Ready(Some(error));
            }
        }
        let next = match self.first.take() {
            Some(first) => std::task::Poll::Ready(Some(first)),
            None => self.receiver.poll_recv(cx),
        };
        if matches!(next, std::task::Poll::Ready(Some(_))) && self.grant_expired() {
            self.end();
            return std::task::Poll::Ready(Some(Self::renew_grant()));
        }
        if let std::task::Poll::Ready(Some(HubMessage::Snapshot(event))) = &next
            && event.clamped
        {
            // The SDK now opens the effective page as a new intention. Until
            // this handoff, the hub may still supersede the model with a denial.
            self.receiver.close();
            self.terminal.take();
            self.registration.take();
        }
        next
    }
}

/// Bytes a subscriber holds against [`WatchLimits`],
/// given back when it is dropped, however it goes.
struct Charge {
    budget: Arc<WatchBudget>,
    bytes: usize,
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.budget
            .retained
            .fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

/// The options a subscription keeps for its later rounds: the member's
/// clock and no request deadline.
fn standing(options: &CallOptions) -> CallOptions {
    CallOptions {
        external: options.external,
        credentials: options.credentials.clone(),
        principal: options.principal.clone(),
        ..CallOptions::default()
    }
}

/// A refresh's patch from the entry value it diffed against.
#[derive(Clone, Debug)]
struct Delta {
    /// Identity of the value the patch applies to.
    from: u64,
    /// RFC 6902 operations, as a JSON array.
    patch: Arc<str>,
}

struct Entry {
    /// What to evaluate.
    spec: Spec,
    /// Newest evaluation, if any.
    last: Option<Arc<HubEvent>>,
    /// What the newest evaluation observed.
    observed: Option<Observed>,
    /// Live subscribers.
    subscribers: Vec<Subscriber>,
}

impl Entry {
    /// Recheck a queued catch-up against what is installed now. Another
    /// refresh may have covered it while it waited in the pump's queue.
    fn catch_up_mode(
        &self,
        now: u64,
        poll: Duration,
        mut missed: impl FnMut(&mut Observed) -> bool,
    ) -> Option<Mode> {
        if self.observed.as_ref().is_none_or(|observed| {
            missed(&mut observed.clone()) || observed.due_ms(Some(poll)).is_some_and(|at| at <= now)
        }) || self.last.as_ref().is_none_or(|last| {
            self.subscribers
                .iter()
                .any(|subscriber| last.id != subscriber.last.id)
        }) {
            return Some(Mode::Evaluate);
        }
        self.subscribers
            .iter()
            .any(|subscriber| {
                missed(&mut subscriber.access.clone())
                    || subscriber.access.due_ms(None).is_some_and(|at| at <= now)
            })
            .then_some(Mode::Reauthorize)
    }

    /// Publish for a test round that captured every subscriber.
    #[cfg(test)]
    fn publish(
        &mut self,
        event: Arc<HubEvent>,
        delta: Option<&Delta>,
        observed: Option<Observed>,
    ) -> bool {
        self.publish_reporting(event, delta, observed, u64::MAX, &mut |_, _, _| {})
    }

    /// Publish to the subscribers captured by this round, with their own
    /// decisions. Report each delivery or closed/full queue, and return true
    /// when a later subscriber needs a fresh round.
    fn publish_reporting(
        &mut self,
        event: Arc<HubEvent>,
        delta: Option<&Delta>,
        observed: Option<Observed>,
        next_subscriber: u64,
        report: &mut dyn FnMut(u64, Delivery, usize),
    ) -> bool {
        let mut held = false;
        // Streams holding the same hub value share the (possibly large) byte
        // comparison as well as the patch. A candidate already proved change.
        let latest = self.last.as_ref().map(|last| {
            let unchanged = event.incarnation == last.incarnation
                && !delta.is_some_and(|patch| patch.from == last.id)
                && event.value == last.value;
            (last.id, unchanged)
        });
        self.subscribers.retain_mut(|subscriber| {
            if subscriber.tx.is_closed() {
                report(subscriber.id, Delivery::Ended, 0);
                return false;
            }
            // The serial pump decides every captured subscriber on its read view.
            // A later registration can have the same revision and millisecond on
            // another key catalog. Its initial decision cannot authorize this frame.
            if subscriber.id >= next_subscriber {
                held = true;
                return true;
            }
            let history_changed = event.incarnation != subscriber.last.incarnation;
            if !history_changed && event.revision < subscriber.last.revision {
                report(subscriber.id, Delivery::Unchanged, 0);
                return true;
            }
            if subscriber.authorized_incarnation != event.incarnation
                || (subscriber.authorized_at, subscriber.access.evaluated_ms)
                    < (event.revision, event.evaluated_ms)
            {
                held = true;
                return true;
            }
            let unchanged = match latest {
                Some((id, unchanged)) if id == subscriber.last.id => unchanged,
                _ => event.value == subscriber.last.value,
            };
            if !history_changed && unchanged {
                subscriber.last = event.clone();
                report(subscriber.id, Delivery::Unchanged, 0);
                return true;
            }
            if subscriber.last.clamped || (history_changed && subscriber.terminal.is_some()) {
                // The old baseline may still be in the first frame or a queued
                // patch. Retire that queue before a page from a new history is
                // delivered, or if a pending contraction became obsolete.
                subscriber.end(HubMessage::Error {
                    origin: None,
                    status: 503,
                    code: PAGE_RESYNC.into(),
                    message: "the page baseline changed; reopen the page".into(),
                    details: None,
                    retry_after_ms: None,
                });
                report(subscriber.id, Delivery::Ended, 0);
                return false;
            }
            let message = match delta {
                Some(delta)
                    if !event.clamped
                        && !history_changed
                        && subscriber.deltas
                        && delta.from == subscriber.last.id
                        && patch_fits(
                            delta.patch.len(),
                            event.value.len(),
                            subscriber.delivered,
                        ) =>
                {
                    HubMessage::Delta(HubDelta {
                        revision: event.revision,
                        id: event.id,
                        base: subscriber.delivered,
                        patch: delta.patch.clone(),
                    })
                }
                _ => HubMessage::Snapshot((*event).clone()),
            };
            let bytes = match &message {
                HubMessage::Delta(delta) => delta.patch.len(),
                _ => event.value.len(),
            };
            let sent = subscriber.tx.try_send(message).is_ok();
            if sent {
                subscriber.last = event.clone();
                subscriber.delivered = event.id;
                report(subscriber.id, Delivery::Delivered, bytes);
            } else {
                if subscriber.terminal.is_some() {
                    subscriber.end(HubMessage::Error {
                        origin: None,
                        status: 503,
                        code: "overloaded".into(),
                        message: "page delivery fell behind; reopen the page".into(),
                        details: None,
                        retry_after_ms: None,
                    });
                }
                report(subscriber.id, Delivery::Ended, 0);
            }
            sent
        });
        if self.last.as_ref().is_none_or(|last| {
            last.incarnation != event.incarnation || event.revision >= last.revision
        }) {
            self.last = Some(event);
            if observed.is_some() {
                self.observed = observed;
            }
        }
        held
    }

    /// End every subscriber's stream with an error event.
    fn fail(self, message: &HubMessage) {
        for mut subscriber in self.subscribers {
            subscriber.end(message.clone());
        }
    }

    /// End only streams captured before this round's barrier or reader failed.
    /// Later registrations already succeeded on their own views.
    fn fail_round(
        &mut self,
        next_subscriber: u64,
        message: &HubMessage,
        mut ended: impl FnMut(u64),
    ) -> bool {
        let captured = self
            .subscribers
            .partition_point(|subscriber| subscriber.id < next_subscriber);
        for mut subscriber in self.subscribers.drain(..captured) {
            subscriber.end(message.clone());
            ended(subscriber.id);
        }
        !self.subscribers.is_empty()
    }

    /// The earliest wall-clock instant the clock may change the
    /// entry's result or one of its subscribers' access decisions.
    fn due_ms(&self, poll: Duration) -> Option<u64> {
        let evaluation = self
            .observed
            .as_ref()
            .and_then(|observed| observed.due_ms(Some(poll)));
        self.subscribers
            .iter()
            .filter_map(|subscriber| subscriber.access.due_ms(None))
            .chain(evaluation)
            .min()
    }

    /// Whether a key-catalog change calls for a round: an evaluating one
    /// when the result resolved a managed key, else a reauthorizing one
    /// when a subscriber's decision did.
    fn keyed(&self) -> Option<Mode> {
        if self
            .observed
            .as_ref()
            .is_none_or(|observed| observed.certificate.reads_keys())
        {
            return Some(Mode::Evaluate);
        }
        self.subscribers
            .iter()
            .any(|subscriber| subscriber.access.certificate.reads_keys())
            .then_some(Mode::Reauthorize)
    }

    /// Whether commits to its database through `revision` call for a
    /// round: an evaluating one when the result may have changed, else
    /// a reauthorizing one when a subscriber's decision may have.
    fn woken(&mut self, reader: &EngineReader, code: &CodeVersion, revision: u64) -> Option<Mode> {
        let db = self.spec.db.clone();
        let evaluate = self
            .observed
            .as_mut()
            .is_none_or(|observed| observed.stale(reader, &db, code, revision));
        if evaluate {
            return Some(Mode::Evaluate);
        }
        self.subscribers
            .iter_mut()
            .any(|subscriber| subscriber.access.stale(reader, &db, code, revision))
            .then_some(Mode::Reauthorize)
    }
}

/// What a round does besides reauthorizing every subscriber.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// Evaluate the query too, behind a fresh-read barrier.
    Evaluate,
    /// Only reauthorize, on this member's own state.
    Reauthorize,
}

/// One entry's refresh: what to evaluate and whom to reauthorize.
struct Round {
    mode: Mode,
    key: QueryKey,
    spec: Spec,
    presented: Vec<(u64, Arc<CallOptions>, bool)>,
    /// The entry's newest value, for the delta; `None` when no
    /// subscriber takes deltas.
    previous: Option<Arc<HubEvent>>,
}

/// A subscriber's fresh access decision.
#[derive(Clone)]
enum Verdict {
    /// Still authorized, as the entry's principal, by a decision that
    /// observed this.
    Keep(Observed),
    /// End the stream with this message.
    End(HubMessage),
}

/// A round's new evaluation.
struct Evaluation {
    clamped: bool,
    value: Vec<u8>,
    /// The clock it read.
    evaluated_ms: u64,
    /// Patch from the round's previous value, when smaller than the
    /// value itself.
    delta: Option<Delta>,
    observed: Observed,
}

/// One entry's refreshed state, all decided on one view.
struct Refreshed {
    revision: u64,
    incarnation: u64,
    verdicts: HashMap<u64, Verdict>,
    /// The new evaluation, unless the round only reauthorized or no
    /// subscriber kept access.
    evaluation: Option<Evaluation>,
}

/// Compare complete SSE frame lengths for the wire ID this subscriber holds.
/// The revision, new ID and final delimiters cancel. Null is the shortest
/// possible history, so a patch that wins this comparison always saves bytes.
fn patch_fits(patch_len: usize, snapshot_len: usize, base: u64) -> bool {
    let digits = base.checked_ilog10().unwrap_or(0) as usize + 1;
    b"patch".len() + br#","base":,"patch":"#.len() + digits + patch_len
        < b"snapshot".len() + br#","history":null,"value":"#.len() + snapshot_len
}

/// The patch computed once for the subscribers that can use this base.
fn delta(previous: &HubEvent, next: &[u8]) -> Option<Delta> {
    if previous.value == next {
        return None;
    }
    let before = flower_protocol::json::parse_json(&previous.value).ok()?;
    let after = flower_protocol::json::parse_json(next).ok()?;
    let operations = crate::json_patch::diff(&before, &after)?;
    let patch = serde_json::to_string(&operations).ok()?;
    (patch.len() < next.len()).then(|| Delta {
        from: previous.id,
        patch: patch.into(),
    })
}

impl Round {
    fn needs_fence(&self) -> bool {
        self.mode == Mode::Evaluate || self.key.window.is_some()
    }

    /// Capture one round under the entry lock. Snapshot-only and access-only
    /// rounds release the prior value as soon as the hub advances.
    fn new(mode: Mode, key: &QueryKey, entry: &Entry) -> Self {
        let mut wants_delta = false;
        let presented = entry
            .subscribers
            .iter()
            .filter(|subscriber| !subscriber.tx.is_closed())
            .map(|subscriber| {
                let eligible = mode == Mode::Evaluate
                    && subscriber.deltas
                    && entry
                        .last
                        .as_ref()
                        .is_some_and(|last| last.id == subscriber.last.id);
                wants_delta |= eligible;
                (subscriber.id, subscriber.options.clone(), eligible)
            })
            .collect();
        Round {
            mode,
            key: key.clone(),
            spec: entry.spec.clone(),
            presented,
            previous: if wants_delta {
                entry.last.clone()
            } else {
                None
            },
        }
    }

    /// Reauthorize every subscriber on one view and evaluate the query
    /// there as the entry's principal. Subscribers presenting the same
    /// credentials and asserted principal share one decision.
    fn run(self, reader: &EngineReader) -> Result<Refreshed, NodeError> {
        let Spec {
            db,
            module,
            name,
            args,
            options,
        } = &self.spec;
        // One clock for every decision and the evaluation, so each
        // validity is relative to what they read.
        let page_options = self.key.window.map(|_| bounded_options(options));
        let options = page_options.as_ref().unwrap_or(options);
        let timestamp = options.timestamp_ms.unwrap_or_else(now_ms);
        let view = reader.view().map_err(failed)?;
        if self.key.window.is_some() {
            view.serving(db).map_err(failed)?;
        }
        let revision = view.revision(db).map_err(failed)?;
        let incarnation = view.incarnation(db).map_err(failed)?;
        let error_limit = if self.key.window.is_some() {
            flower_protocol::pagination::MAX_PAGE_BYTES / 2
        } else {
            error::SSE_LIMIT
        };
        let authorize = if self.key.window.is_some() {
            ReadView::authorize_page_certified
        } else {
            ReadView::authorize_certified
        };
        let mut decided = HashMap::new();
        let mut authorized = None;
        let mut verdicts = HashMap::with_capacity(self.presented.len());
        let mut wants_delta = false;
        for (id, presented, eligible) in &self.presented {
            let memo = presentation_key(presented)?;
            let verdict = match decided.entry(memo) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let presented = CallOptions {
                        timestamp_ms: Some(timestamp),
                        deadline: options.deadline,
                        ..(**presented).clone()
                    };
                    let verdict = match authorize(&view, db, module, name, args, &presented) {
                        Err(failure) => Verdict::End(HubMessage::authorization_error(
                            &failure,
                            error_limit,
                            self.key.window.is_some(),
                        )),
                        Ok((decision, _))
                            if principal_bytes(decision.principal())?
                                != self.key.principal.as_ref() =>
                        {
                            Verdict::End(HubMessage::scope_changed())
                        }
                        Ok((decision, certificate)) => {
                            let until = self.key.window.and(decision.grant_until_ms());
                            authorized.get_or_insert(decision);
                            Verdict::Keep(Observed::on(
                                &view,
                                db,
                                Arc::new(certificate),
                                timestamp,
                                until,
                            )?)
                        }
                    };
                    entry.insert(verdict)
                }
            };
            wants_delta |= *eligible && matches!(verdict, Verdict::Keep(_));
            verdicts.insert(*id, verdict.clone());
        }
        let result = authorized
            .filter(|_| self.mode == Mode::Evaluate)
            .map(|authorized| {
                let options = CallOptions {
                    timestamp_ms: Some(timestamp),
                    ..options.clone()
                };
                let Rendered {
                    value,
                    certificate,
                    clamped,
                    binding,
                } = evaluate(&view, db, &authorized, args, &options, self.key.window)?;
                if binding != self.key.page_binding {
                    return Err(NodeError::Failure {
                        code: SCOPE_CHANGED.into(),
                        message: "the declared page plan changed; reopen the page".into(),
                    });
                }
                Ok(Evaluation {
                    clamped,
                    delta: self
                        .previous
                        .as_deref()
                        .filter(|previous| wants_delta && previous.incarnation == incarnation)
                        .and_then(|previous| delta(previous, &value)),
                    value,
                    evaluated_ms: timestamp,
                    observed: Observed::on(&view, db, certificate, timestamp, None)?,
                })
            })
            .transpose();
        if self.key.window.is_some() {
            for verdict in verdicts.values_mut() {
                if let Verdict::Keep(access) = verdict
                    && let Err(failure) = view.check_page_keys(access.certificate.reads_keys())
                {
                    *verdict =
                        Verdict::End(HubMessage::problem(&failed(failure), error_limit, true));
                }
            }
        }
        let evaluation = match result {
            Ok(evaluation) => evaluation,
            Err(error) => {
                // A failed authorized evaluation can contain application details.
                // Subscribers denied on this view retain their own terminal error.
                let message = HubMessage::problem(&error, error_limit, self.key.window.is_some());
                for verdict in verdicts.values_mut() {
                    if matches!(verdict, Verdict::Keep(_)) {
                        *verdict = Verdict::End(message.clone());
                    }
                }
                None
            }
        };
        Ok(Refreshed {
            revision,
            incarnation,
            verdicts,
            evaluation,
        })
    }

    /// Run under a refresh permit: in parallel with other refreshes and
    /// with queries, within the node's evaluation pool. Callers
    /// linearize first.
    async fn refresh(self, node: &Node) -> Result<Refreshed, NodeError> {
        let permit = node
            .admission()
            .acquire(Class::Refresh, &self.spec.db, 0)
            .await?;
        // Evaluator spans are the delivery's children, when one traces.
        let span = tracing::Span::current();
        node.with_reader(move |reader| {
            let _entered = span.enter();
            let _permit = permit;
            self.run(reader)
        })
        .await
    }
}

/// A commit that woke watches: when the hub heard of it, the revision
/// it made, and the sampled writer batch that committed it.
#[derive(Clone, Debug)]
struct Wake {
    at: std::time::Instant,
    revision: u64,
    batch: Option<SpanContext>,
}

/// The write-woken deliveries of one refresh, observed when telemetry
/// is on: `flower.watch.delivery.duration` for every subscriber of an
/// evaluating round, from the wake to its changed result enqueued, its
/// result found unchanged, or its watch ended; and a
/// `flower.watch.deliver` span, a child of its `/v1/watch` request's,
/// for each subscriber in a sampled trace (the round's evaluation runs
/// inside the first one's).
struct Deliveries {
    observer: Arc<Observer>,
    wake: Wake,
    /// Subscribers watched, with their spans when sampled.
    watched: HashMap<u64, Option<tracing::Span>>,
    /// Each entry's span its round runs in.
    rounds: HashMap<QueryKey, tracing::Span>,
}

impl Deliveries {
    fn new(observer: Arc<Observer>, wake: Wake) -> Self {
        Deliveries {
            observer,
            wake,
            watched: HashMap::new(),
            rounds: HashMap::new(),
        }
    }

    /// Watch the deliveries to `entry`'s subscribers.
    fn watch(&mut self, key: &QueryKey, entry: &Entry) {
        for subscriber in &entry.subscribers {
            let span = subscriber
                .trace
                .as_ref()
                .filter(|trace| trace.is_sampled())
                .map(|trace| {
                    let span = tracing::info_span!(
                        target: OTEL_TARGET,
                        parent: None,
                        "flower.watch.deliver",
                        flower.watch.woken_revision = telemetry::int(self.wake.revision),
                        flower.watch.revision = tracing::field::Empty,
                        flower.watch.bytes = tracing::field::Empty,
                        flower.watch.delay_ms = tracing::field::Empty,
                        flower.group = self.observer.group(),
                        outcome = tracing::field::Empty,
                    );
                    telemetry::adopt(&span, trace);
                    if let Some(batch) = &self.wake.batch {
                        telemetry::link(&span, batch);
                    }
                    span
                });
            if let Some(span) = &span {
                self.rounds
                    .entry(key.clone())
                    .or_insert_with(|| span.clone());
            }
            self.watched.insert(subscriber.id, span);
        }
    }

    /// The span `key`'s round runs in.
    fn round(&self, key: &QueryKey) -> tracing::Span {
        self.rounds
            .get(key)
            .cloned()
            .unwrap_or_else(tracing::Span::none)
    }

    /// Subscriber `id`'s delivery ended with `outcome`: `bytes` sent at
    /// `revision` when delivered.
    fn report(&mut self, id: u64, outcome: Delivery, revision: u64, bytes: usize) {
        let Some(span) = self.watched.remove(&id) else {
            return;
        };
        let elapsed = self.wake.at.elapsed();
        self.observer.watch_delivery(outcome, elapsed);
        if let Some(span) = span {
            span.record("outcome", outcome.name());
            span.record("flower.watch.delay_ms", elapsed.as_secs_f64() * 1000.0);
            if outcome == Delivery::Delivered {
                span.record("flower.watch.revision", telemetry::int(revision));
                span.record("flower.watch.bytes", telemetry::int(bytes));
            }
        }
    }
}

/// What a subscriber presents to the hook, as bytes: credentials and the
/// asserted principal.
fn presentation_key(options: &CallOptions) -> Result<Vec<u8>, NodeError> {
    let mut key =
        render(options.credentials.as_ref().unwrap_or(&Value::Null)).map_err(engine_error)?;
    key.push(0);
    key.extend(principal_bytes(options.principal.as_ref())?);
    Ok(key)
}

/// A first subscription's decision and evaluation, on one view.
pub(crate) struct Rendered {
    pub value: Vec<u8>,
    pub certificate: Arc<Certificate>,
    pub clamped: bool,
    pub binding: Option<[u8; 32]>,
}

/// Evaluate only under the access decision made on this snapshot.
fn evaluate(
    view: &ReadView,
    db: &[u8],
    authorized: &Authorized,
    args: &Value,
    options: &CallOptions,
    window: Option<Window>,
) -> Result<Rendered, NodeError> {
    if let Some(window) = window {
        if view.incarnation(db).map_err(failed)? == 0 {
            return Err(NodeError::Failure {
                code: "page_history_unavailable".into(),
                message: "database history is initializing".into(),
            });
        }
        let bounded = CallOptions {
            timestamp_ms: options.timestamp_ms,
            ..bounded_options(options)
        };
        return window_bytes(view, db, authorized, args, &bounded, window);
    }
    let (value, certificate) = view
        .query_certified(db, authorized, args, options)
        .map_err(NodeError::application)?;
    Ok(Rendered {
        value: render(&value).map_err(engine_error)?,
        certificate,
        clamped: false,
        binding: None,
    })
}

struct First {
    binding: Option<[u8; 32]>,
    clamped: bool,
    args: Arc<Value>,
    incarnation: u64,
    authorized: Authorized,
    access: Observed,
    revision: u64,
    value: Vec<u8>,
    observed: Observed,
    evaluated_ms: u64,
}

/// Sleep until the wall clock reaches `at` (milliseconds), or forever.
async fn sleep_until_ms(at: Option<u64>) {
    match at {
        Some(at) => tokio::time::sleep(Duration::from_millis(at.saturating_sub(now_ms()))).await,
        None => std::future::pending().await,
    }
}

/// The watch hub over a node.
pub struct Hub {
    node: Arc<Node>,
    /// Start observing commits before any first snapshot can pin its view.
    notices: std::sync::Mutex<
        Option<tokio::sync::broadcast::Receiver<flower_cluster::types::CommitNotice>>,
    >,
    /// Advanced before rescanning after an overrun. A concurrent first
    /// evaluation may predate a lost notice even for a newly registered key.
    notice_gaps: AtomicU64,
    /// Set under the entry lock before the final drain.
    stopped: AtomicBool,
    entries: Arc<Mutex<HashMap<QueryKey, Entry>>>,
    next_id: AtomicU64,
    /// The last identity given a published value.
    next_event: AtomicU64,
    /// Entries with a subscriber held back or a change possibly
    /// missed, for another round.
    behind: std::sync::Mutex<HashSet<QueryKey>>,
    /// The newest revision of each database whose commit notice the
    /// pump handled; held under the entry table's lock.
    noticed: std::sync::Mutex<HashMap<Vec<u8>, u64>>,
    /// The earliest instant (wall-clock milliseconds) the clock may
    /// change some entry.
    due: std::sync::Mutex<Option<u64>>,
    /// Query evaluations refresh rounds ran.
    evaluations: AtomicU64,
    wake: Notify,
    page_started: Notify,
    reauthorize: Duration,
    poll: Duration,
    limits: WatchLimits,
}

impl Hub {
    /// Open a hub; [`Hub::run`] pumps it until stopped.
    pub fn new(node: Arc<Node>) -> Self {
        Self::new_with_limits(node, WatchLimits::default())
    }

    /// Open a hub sharing the member's watch budget.
    pub fn new_with_limits(node: Arc<Node>, limits: WatchLimits) -> Self {
        Hub {
            notices: std::sync::Mutex::new(Some(node.subscribe_commits())),
            notice_gaps: AtomicU64::new(0),
            stopped: AtomicBool::new(false),
            node,
            entries: Arc::new(Mutex::new(HashMap::new())),
            next_id: AtomicU64::new(0),
            next_event: AtomicU64::new(0),
            behind: std::sync::Mutex::new(HashSet::new()),
            noticed: std::sync::Mutex::new(HashMap::new()),
            due: std::sync::Mutex::new(None),
            evaluations: AtomicU64::new(0),
            wake: Notify::new(),
            page_started: Notify::new(),
            reauthorize: REAUTHORIZE_INTERVAL,
            poll: POLL_INTERVAL,
            limits,
        }
    }

    /// The active queue size and input budget.
    pub fn limits(&self) -> &WatchLimits {
        &self.limits
    }

    /// Set the input budget for all hubs sharing these limits. Existing
    /// subscriptions keep their charges. New ones past the limit are refused.
    pub fn with_max_retained_bytes(self, bytes: usize) -> Self {
        self.limits.budget.limit.store(bytes, Ordering::Relaxed);
        self
    }

    /// Reauthorize every subscriber at least this often, commits or not.
    pub fn with_reauthorize_interval(mut self, interval: Duration) -> Self {
        self.reauthorize = interval;
        self
    }

    /// Refresh results that polled the clock this often.
    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll = interval;
        self
    }

    /// Query evaluations refresh rounds ran since the hub opened (first
    /// snapshots not included), for tests and metrics.
    pub fn evaluations(&self) -> u64 {
        self.evaluations.load(Ordering::Relaxed)
    }

    /// A fresh identity for a published value.
    fn event_id(&self) -> u64 {
        self.next_event.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Ask the pump for another evaluating round on `key`.
    fn catch_up(&self, key: QueryKey) {
        self.behind
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key);
        self.wake.notify_one();
    }

    /// The newest noticed revision of `db`.
    fn noticed(&self, db: &[u8]) -> Option<u64> {
        self.noticed
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(db)
            .copied()
    }

    /// Note that the clock may change something at `at`.
    fn schedule(&self, at: Option<u64>) {
        let Some(at) = at else {
            return;
        };
        let mut due = self
            .due
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if due.is_none_or(|due| at < due) {
            *due = Some(at);
            // The pump sleeps until the instant it last read: wake it
            // to sleep until this earlier one.
            self.wake.notify_one();
        }
    }

    /// The earliest scheduled instant.
    fn next_due(&self) -> Option<u64> {
        *self
            .due
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether commits the pump already handled may have changed what
    /// an evaluation installed late observed: the pump checked them
    /// against what the entry held then.
    fn missed(&self, db: &[u8], observed: &mut Observed) -> bool {
        // A key change that began or ended since its snapshot may have
        // been handled already: what resolved a key may predate it.
        if observed.certificate.reads_keys() && observed.keys != self.node.reader().key_mark() {
            return true;
        }
        let Some(noticed) = self.noticed(db) else {
            return false;
        };
        let code = self.node.reader().code_version(db);
        observed.stale(self.node.reader(), db, &code, noticed)
    }

    /// Decide access and evaluate a first snapshot on one reader view,
    /// under a query admission permit. With `declared` (a replica-local
    /// read, unproved), `None` when the view's catalog no longer
    /// declares it so, for the caller to prove a fresh read instead.
    #[allow(clippy::too_many_arguments)]
    async fn first(
        &self,
        db: &[u8],
        module: &str,
        name: &str,
        args: &Value,
        options: &CallOptions,
        declared: Option<ReadConsistency>,
        window: Option<Window>,
    ) -> Result<Option<First>, NodeError> {
        let bytes = input_bytes(args) + module.len() + name.len();
        let permit = self
            .node
            .admission()
            .acquire(Class::Query, db, bytes)
            .await?;
        let (db, module, name, args, options) = (
            db.to_vec(),
            module.to_string(),
            name.to_string(),
            args.clone(),
            options.clone(),
        );
        self.node
            .with_reader(move |reader| {
                let _permit = permit;
                let mut options = if window.is_some() {
                    bounded_options(&options)
                } else {
                    options
                };
                let timestamp = *options.timestamp_ms.get_or_insert_with(now_ms);
                let view = reader.view().map_err(failed)?;
                if declared.is_some()
                    && view.call_consistency(&db, &module, &name, &options) != declared
                {
                    return Ok(None);
                }
                if window.is_some() {
                    view.serving(&db).map_err(failed)?;
                }
                let authorize = if window.is_some() {
                    ReadView::authorize_page_certified
                } else {
                    ReadView::authorize_certified
                };
                let (authorized, access) =
                    authorize(&view, &db, &module, &name, &args, &options).map_err(failed)?;
                let result = evaluate(&view, &db, &authorized, &args, &options, window);
                if window.is_some() {
                    view.check_page_keys(access.reads_keys()).map_err(failed)?;
                }
                let Rendered {
                    value,
                    certificate,
                    clamped,
                    binding,
                } = result?;
                Ok(Some(First {
                    binding,
                    clamped,
                    args: Arc::new(args),
                    incarnation: view.incarnation(&db).map_err(failed)?,
                    access: Observed::on(
                        &view,
                        &db,
                        Arc::new(access),
                        timestamp,
                        window.and(authorized.grant_until_ms()),
                    )?,
                    observed: Observed::on(&view, &db, certificate, timestamp, None)?,
                    authorized,
                    revision: view.revision(&db).map_err(failed)?,
                    value,
                    evaluated_ms: timestamp,
                }))
            })
            .await
    }

    /// Subscribe to an alias for whole snapshots; see
    /// [`Hub::subscribe_with`].
    pub async fn subscribe(
        &self,
        db: &[u8],
        module: &str,
        name: &str,
        args: &Value,
        options: &CallOptions,
    ) -> Result<(HubEvent, mpsc::Receiver<HubMessage>), NodeError> {
        self.subscribe_with(db, module, name, args, options, false)
            .await
    }

    /// Subscribe to an alias: read it the way the query declares (see
    /// [`Node::plan_read`]), deciding access and evaluating on one reader
    /// view, then register for later changes. With `deltas`, later
    /// values may arrive as [`HubMessage::Delta`]. Returns the initial
    /// event plus the stream. Denials, evaluation failures (unknown
    /// aliases, stale replicas, unproved fresh reads) surface here,
    /// before any streaming starts. Fresh-read proofs run without
    /// holding the entry table.
    pub async fn subscribe_with(
        &self,
        db: &[u8],
        module: &str,
        name: &str,
        args: &Value,
        options: &CallOptions,
        deltas: bool,
    ) -> Result<(HubEvent, mpsc::Receiver<HubMessage>), NodeError> {
        self.subscribe_view(db, module, name, args, options, deltas, None)
            .await
            .map(|(initial, stream)| (initial, stream.receiver))
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn subscribe_view(
        &self,
        db: &[u8],
        module: &str,
        name: &str,
        args: &Value,
        options: &CallOptions,
        deltas: bool,
        window: Option<Window>,
    ) -> Result<(HubEvent, DeliveryStream), NodeError> {
        // Charge before copying credentials or starting a read. Include the
        // live page model, queued frames and patch in the same process budget.
        let encoded_args = render(args).map_err(engine_error)?;
        let page_bytes = window.map_or(0, |_| 5 * flower_protocol::pagination::MAX_PAGE_BYTES);
        let charge = Arc::new(
            self.limits
                .charge(page_bytes + encoded_args.len() + presentation_key(options)?.len())?,
        );
        // Later rounds run on the member's clock without the request's
        // deadline; the first snapshot keeps the deadline, never a
        // pinned clock.
        let standing = Arc::new(standing(options));
        let options = &CallOptions {
            deadline: options.deadline,
            ..(*standing).clone()
        };
        let declared = if window.is_some() {
            self.node.read_barrier().await?;
            None
        } else {
            match self
                .node
                .plan_read(db, module, name, options, &ReadOptions::default())
                .await?
            {
                ReadPlan::Local { declared, .. } => Some(declared),
                ReadPlan::Proved(_) => None,
            }
        };
        let gaps = self.notice_gaps.load(Ordering::Acquire);
        let first = match self
            .first(db, module, name, args, options, declared, window)
            .await?
        {
            Some(first) => first,
            // A deployment changed how it reads meanwhile: read fresh.
            None => {
                self.node.read_barrier().await?;
                self.first(db, module, name, args, options, None, window)
                    .await?
                    .ok_or_else(|| NodeError::Fatal("a fresh read declined".to_string()))?
            }
        };
        let First {
            binding,
            clamped,
            args: shared_args,
            incarnation,
            authorized,
            mut access,
            revision,
            value,
            mut observed,
            evaluated_ms,
        } = first;
        let key = QueryKey {
            db: db.to_vec(),
            module: module.to_string(),
            name: name.to_string(),
            args: encoded_args.into(),
            principal: principal_bytes(authorized.principal())?.into(),
            window,
            page_binding: binding,
            external: options.external,
        };
        let event = Arc::new(HubEvent {
            clamped,
            incarnation,
            revision,
            value: value.into(),
            id: self.event_id(),
            evaluated_ms,
        });
        // A live page budgets at most two data frames. Its terminal
        // signal never competes for a slot in the ordinary event queue.
        let capacity = self.limits.queue_events;
        let (tx, rx) = mpsc::channel(if window.is_some() {
            capacity.min(2)
        } else {
            capacity
        });
        let (terminal, signal) = window.map(|_| oneshot::channel()).unzip();
        let grant_until = window.map(|_| {
            Arc::new(AtomicU64::new(
                access.due_ms(Some(self.reauthorize)).unwrap_or(u64::MAX),
            ))
        });
        let mut rx = DeliveryStream {
            registration: None,
            receiver: rx,
            terminal: signal,
            grant_until: grant_until.clone(),
            first: None,
            _charge: window.map(|_| charge.clone()),
        };
        let behind = {
            let mut entries = self.entries.lock().await;
            if self.stopped.load(Ordering::Relaxed) {
                // A first read that finished during shutdown gets the same
                // terminal frame as a registration just before the drain.
                if let Some(terminal) = terminal {
                    let _ = terminal.send(HubMessage::shutdown());
                } else {
                    let _ = tx.try_send(HubMessage::shutdown());
                }
                return Ok(((*event).clone(), rx));
            }
            // Commits the pump handled before this registration were
            // checked against what the entry held, not against this
            // evaluation or decision.
            let access_missed = self.missed(db, &mut access);
            let gap = self.notice_gaps.load(Ordering::Acquire) != gaps;
            if window.is_some()
                && (access_missed
                    || gap
                    || access
                        .due_ms(Some(self.reauthorize))
                        .is_some_and(|at| at <= now_ms()))
            {
                // A revocation or history transition may already have passed
                // the pump while this read was in flight. Do not enqueue its
                // historical first frame ahead of the fresh access decision.
                return Err(NodeError::Failure {
                    code: PAGE_RESYNC.into(),
                    message: "page authorization changed while opening; reopen the page".into(),
                });
            }
            let missed = self.missed(db, &mut observed) || access_missed;
            let entry = entries.entry(key.clone()).or_insert_with(|| Entry {
                spec: Spec {
                    db: db.to_vec(),
                    module: module.to_string(),
                    name: name.to_string(),
                    args: shared_args,
                    options: CallOptions {
                        external: standing.external,
                        ..CallOptions::default()
                    },
                },
                last: None,
                observed: None,
                subscribers: Vec::new(),
            });
            // The pump owns an active entry's certificate and due time. Installing
            // this new subscriber's observation could hide a pending wake from all
            // older subscribers. Equal bytes can share the hub's base identity.
            let (held, different) = match &entry.last {
                None => {
                    self.schedule(observed.due_ms(Some(self.poll)));
                    entry.last = Some(event.clone());
                    entry.observed = Some(observed);
                    (event.clone(), false)
                }
                Some(last) if last.incarnation == incarnation && last.value == event.value => {
                    (last.clone(), false)
                }
                Some(_) => (event.clone(), true),
            };
            if gap {
                entry.observed = None;
            }
            self.schedule(access.due_ms(None));
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            if window.is_some() {
                rx.registration = Some(PageRegistration {
                    entries: Arc::downgrade(&self.entries),
                    key: key.clone(),
                    subscriber: id,
                });
            }
            entry.subscribers.push(Subscriber {
                id,
                tx,
                terminal,
                grant_until,
                options: standing,
                authorized_at: event.revision,
                authorized_incarnation: incarnation,
                access,
                last: held,
                delivered: event.id,
                deltas,
                trace: telemetry::current_context(),
                _charge: charge,
            });
            different || missed || gap
        };
        if behind {
            self.catch_up(key);
        }
        if window.is_some() {
            self.page_started.notify_one();
        }
        Ok(((*event).clone(), rx))
    }

    /// Pump commit notices into refreshes until `stop` turns true or the
    /// node's notices close. Lag overruns refresh every entry; the
    /// reauthorization tick reauthorizes every subscriber. Stopping ends
    /// every subscriber's stream.
    pub async fn run(self: Arc<Self>, stop: watch::Receiver<bool>) {
        tokio::select! {
            () = self.run_rounds(stop) => {}
            () = self.monitor_page_authority() => unreachable!("monitor ends with the pump"),
        }
    }

    async fn run_rounds(&self, mut stop: watch::Receiver<bool>) {
        let Some(mut notices) = self
            .notices
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        else {
            return;
        };

        let mut reauthorize = tokio::time::interval_at(
            tokio::time::Instant::now() + self.reauthorize,
            self.reauthorize,
        );
        let mut bounds = tokio::time::interval(BOUND_CHECK_INTERVAL);
        bounds.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        while !*stop.borrow() {
            let due = self.next_due();
            tokio::select! {
                notice = notices.recv() => {
                    match notice {
                        Ok(notice) if notice.keys => self.keys_changed(&notice.db).await,
                        Ok(notice) => {
                            if notice.db == flower_engine::catalog::CATALOG_DB {
                                // An unplaced database on root can acquire another owner.
                                self.notice_gaps.fetch_add(1, Ordering::Release);
                                self.refresh_where(|key, _| key.window.map(|_| Mode::Evaluate)).await;
                            }
                            self.commit(&notice.db, notice.revision, notice.batch).await
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            self.notice_gaps.fetch_add(1, Ordering::Release);
                            self.refresh_where(|_, _| Some(Mode::Evaluate)).await
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
                () = self.wake.notified() => {
                    let behind: HashSet<QueryKey> = self
                        .behind
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .drain()
                        .collect();
                    self.refresh_where(|key, entry| {
                        behind.contains(key).then(|| {
                            entry.catch_up_mode(now_ms(), self.poll, |observed| self.missed(&key.db, observed))
                        }).flatten()
                    })
                        .await;
                }
                () = sleep_until_ms(due) => self.refresh_due().await,
                _ = reauthorize.tick() => self.refresh_where(|_, _| Some(Mode::Reauthorize)).await,
                _ = bounds.tick() => self.recheck_bounds().await,
                changed = stop.changed() => {
                    if changed.is_err() {
                        break;
                    }
                }
            }
        }
        let stopped = HubMessage::shutdown();
        let mut entries = self.entries.lock().await;
        self.stopped.store(true, Ordering::Relaxed);
        for (_, entry) in entries.drain() {
            entry.fail(&stopped);
        }
    }

    /// Handle a commit notice: refresh the entries on `db` whose result
    /// or access the commits through `revision` may have changed, and
    /// only those.
    async fn commit(&self, db: &[u8], revision: u64, batch: Option<SpanContext>) {
        let woken = std::time::Instant::now();
        let reader = self.node.reader();
        let code = reader.code_version(db);
        let woken_keys: HashMap<QueryKey, Mode> = {
            let mut entries = self.entries.lock().await;
            {
                let mut noticed = self
                    .noticed
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let newest = noticed.entry(db.to_vec()).or_insert(revision);
                *newest = (*newest).max(revision);
            }
            entries
                .iter_mut()
                .filter(|(key, _)| key.db == db)
                .filter_map(|(key, entry)| {
                    entry
                        .woken(reader, &code, revision)
                        .map(|mode| (key.clone(), mode))
                })
                .collect()
        };
        if !woken_keys.is_empty() {
            let wake = Wake {
                at: woken,
                revision,
                batch,
            };
            self.refresh_woken(|key, _| woken_keys.get(key).copied(), Some(wake))
                .await;
        }
    }

    /// Handle a key-catalog notice for database `db` (empty: any database's
    /// catalog may have changed): evaluate that database's entries whose
    /// result resolved a managed key and reauthorize those where only a
    /// subscriber's decision did (a token check against a revoked key ends
    /// its stream). No revision moved, and other databases resolve keys in
    /// catalogs of their own, so nothing else changed.
    async fn keys_changed(&self, db: &[u8]) {
        // This notice may also be a partition transition or snapshot install,
        // neither of which has to advance the business revision.
        self.notice_gaps.fetch_add(1, Ordering::Release);
        self.refresh_where(|key, entry| {
            if key.window.is_some() && (db.is_empty() || key.db == db) {
                Some(Mode::Evaluate)
            } else if db.is_empty() || key.db == db {
                entry.keyed()
            } else {
                None
            }
        })
        .await;
    }

    /// Refresh the entries whose clock came due: an evaluating round
    /// when the result's validity ended, a reauthorizing one when only a
    /// subscriber's decision's did.
    async fn refresh_due(&self) {
        let now = now_ms();
        *self
            .due
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        let poll = self.poll;
        self.refresh_where(|_, entry| {
            let evaluation = entry
                .observed
                .as_ref()
                .and_then(|observed| observed.due_ms(Some(poll)));
            if evaluation.is_some_and(|at| at <= now) {
                return Some(Mode::Evaluate);
            }
            entry
                .subscribers
                .iter()
                .any(|subscriber| subscriber.access.due_ms(None).is_some_and(|at| at <= now))
                .then_some(Mode::Reauthorize)
        })
        .await;
        // Rounds rescheduled what they refreshed; the rest still waits.
        let entries = self.entries.lock().await;
        for entry in entries.values() {
            self.schedule(entry.due_ms(poll).filter(|at| *at > now));
        }
    }

    /// Recent appends can come from an old leader that lost quorum. One idle
    /// fence covers all page streams. It runs independently of the delivery
    /// pump, so a busy refresh pool cannot delay a known loss of authority.
    async fn monitor_page_authority(&self) {
        loop {
            self.page_started.notified().await;
            loop {
                tokio::time::sleep(BOUND_CHECK_INTERVAL).await;
                let cutoff = {
                    let entries = self.entries.lock().await;
                    if !entries.keys().any(|key| key.window.is_some()) {
                        break;
                    }
                    self.next_id.load(Ordering::Relaxed)
                };
                if let Err(error) = self.node.read_barrier().await {
                    let refusal = HubMessage::from_error(&error);
                    self.entries.lock().await.retain(|key, entry| {
                        key.window.is_none() || entry.fail_round(cutoff, &refusal, |_| {})
                    });
                }
            }
        }
    }

    /// Refresh the entries whose query declares a staleness bound this
    /// member is past now. A member cut off from its leader receives no
    /// commits, so its bounded watches would otherwise keep a snapshot
    /// staler than they allow. The refresh proves a fresh read first,
    /// or ends their streams so clients reconnect where the bound holds.
    async fn recheck_bounds(&self) {
        let staleness = self.node.staleness();
        let reader = self.node.reader();
        let mut past = HashSet::new();
        self.entries.lock().await.retain(|key, entry| {
            // Return idle subscribers' bytes to all groups even when this
            // group has no commits or clock-driven deliveries.
            entry
                .subscribers
                .retain(|subscriber| !subscriber.tx.is_closed());
            if entry.subscribers.is_empty() {
                return false;
            }
            if key.window.is_some() {
                return true;
            }
            if let Some(ReadConsistency::ReplicaLocal {
                max_staleness_ms: Some(bound),
            }) = reader.call_consistency(&key.db, &key.module, &key.name, &entry.spec.options)
                && staleness.is_none_or(|age| age > Duration::from_millis(u64::from(bound)))
            {
                past.insert(key.clone());
            }
            true
        });
        if !past.is_empty() {
            self.refresh_where(|key, _| past.contains(key).then_some(Mode::Evaluate))
                .await;
        }
    }

    /// Refresh the entries `select` picks, each in the mode it picks. One
    /// fresh-read barrier covers all evaluations and numbered reauthorizations.
    /// An evaluation reauthorizes its subscribers and reads the query on one
    /// view. Ordinary access-only rounds install this member's own decisions
    /// before the barrier, including revocations already applied here. Rounds
    /// in each batch run in parallel outside the entry table's lock.
    async fn refresh_where(&self, select: impl Fn(&QueryKey, &Entry) -> Option<Mode>) {
        self.refresh_woken(select, None).await;
    }

    /// [`WatchHub::refresh_where`], for rounds a commit woke when
    /// `wake` says so: each evaluating round's subscribers' deliveries
    /// are observed from the wake (see [`Deliveries`]).
    async fn refresh_woken(
        &self,
        select: impl Fn(&QueryKey, &Entry) -> Option<Mode>,
        wake: Option<Wake>,
    ) {
        let mut deliveries = wake
            .filter(|_| telemetry::enabled())
            .map(|wake| Deliveries::new(self.node.observer().clone(), wake));
        let (fenced, local, next_subscriber) = {
            let entries = self.entries.lock().await;
            let (fenced, local): (Vec<_>, Vec<_>) = entries
                .iter()
                .filter_map(|(key, entry)| {
                    let mode = select(key, entry)?;
                    if mode == Mode::Evaluate
                        && let Some(deliveries) = deliveries.as_mut()
                    {
                        deliveries.watch(key, entry);
                    }
                    Some(Round::new(mode, key, entry))
                })
                .partition(Round::needs_fence);
            (fenced, local, self.next_id.load(Ordering::Relaxed))
        };
        if !local.is_empty() {
            // Install locally decided revocations before waiting for a neighbor's
            // quorum or follower read fence. Both batches keep the same cutoff.
            self.refresh_batch(local, next_subscriber, &mut deliveries, Ok(()))
                .await;
        }
        if !fenced.is_empty() {
            let barrier = self.node.read_barrier().await;
            self.refresh_batch(fenced, next_subscriber, &mut deliveries, barrier)
                .await;
        }
    }

    async fn refresh_batch(
        &self,
        rounds: Vec<Round>,
        next_subscriber: u64,
        deliveries: &mut Option<Deliveries>,
        barrier: Result<(), NodeError>,
    ) {
        let mut evaluations = tokio::task::JoinSet::new();
        let mut results = Vec::with_capacity(rounds.len());
        for round in rounds {
            if let Err(error) = &barrier {
                results.push((round.key, Err(error.clone())));
                continue;
            }
            let node = self.node.clone();
            let key = round.key.clone();
            let span = deliveries
                .as_ref()
                .map_or_else(tracing::Span::none, |deliveries| deliveries.round(&key));
            evaluations.spawn(async move { (key, round.refresh(&node).await) }.instrument(span));
        }
        while let Some(evaluated) = evaluations.join_next().await {
            match evaluated {
                Ok(result) => results.push(result),
                Err(error) => {
                    let error = NodeError::Fatal(format!("refresh failed: {error}"));
                    self.fail_all(&error).await;
                    return;
                }
            }
        }
        let mut behind = HashSet::new();
        let mut entries = self.entries.lock().await;
        for (key, result) in results {
            match result {
                Ok(mut refreshed) => {
                    let Some(entry) = entries.get_mut(&key) else {
                        continue;
                    };
                    // The pump processes commits and installs fresh rounds serially.
                    // This view includes every already-noticed commit in its history.
                    // A higher notice must belong to earlier state, even when no
                    // subscriber from that history remains to witness the transition.
                    if let Some(noticed) = self
                        .noticed
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .get_mut(&key.db)
                    {
                        *noticed = (*noticed).min(refreshed.revision);
                    }
                    if refreshed.evaluation.is_none()
                        && entry
                            .last
                            .as_ref()
                            .is_some_and(|last| last.incarnation != refreshed.incarnation)
                    {
                        // A grant in the replacement history cannot authorize an old
                        // value. Reevaluate the query before publishing a snapshot.
                        entry.observed = None;
                        behind.insert(key.clone());
                    }
                    let mut access_missed = false;
                    // One linear pass, including the case where many subscriptions
                    // end together. A late join has its own first access decision.
                    entry.subscribers.retain_mut(|subscriber| {
                        match refreshed.verdicts.remove(&subscriber.id) {
                            Some(Verdict::Keep(mut access)) => {
                                access_missed |= self.missed(&key.db, &mut access);
                                self.schedule(access.due_ms(None));
                                subscriber.authorized_at = refreshed.revision;
                                subscriber.authorized_incarnation = refreshed.incarnation;
                                if let Some(until) = &subscriber.grant_until {
                                    until.store(
                                        access.due_ms(Some(self.reauthorize)).unwrap_or(u64::MAX),
                                        Ordering::Release,
                                    );
                                }
                                subscriber.access = access;
                                true
                            }
                            Some(Verdict::End(message)) => {
                                subscriber.end(message);
                                if let Some(deliveries) = deliveries.as_mut() {
                                    deliveries.report(subscriber.id, Delivery::Ended, 0, 0);
                                }
                                false
                            }
                            None => true,
                        }
                    });
                    if access_missed {
                        behind.insert(key.clone());
                    }
                    if let Some(evaluation) = refreshed.evaluation {
                        self.evaluations.fetch_add(1, Ordering::Relaxed);
                        let Evaluation {
                            clamped,
                            value,
                            evaluated_ms,
                            delta,
                            mut observed,
                        } = evaluation;
                        if self.missed(&key.db, &mut observed) {
                            behind.insert(key.clone());
                        }
                        self.schedule(observed.due_ms(Some(self.poll)));
                        let event = Arc::new(HubEvent {
                            clamped,
                            incarnation: refreshed.incarnation,
                            revision: refreshed.revision,
                            value: value.into(),
                            id: self.event_id(),
                            evaluated_ms,
                        });
                        let revision = event.revision;
                        let held = match deliveries.as_mut() {
                            Some(deliveries) => entry.publish_reporting(
                                event,
                                delta.as_ref(),
                                Some(observed),
                                next_subscriber,
                                &mut |id, outcome, bytes| {
                                    deliveries.report(id, outcome, revision, bytes);
                                },
                            ),
                            None => entry.publish_reporting(
                                event,
                                delta.as_ref(),
                                Some(observed),
                                next_subscriber,
                                &mut |_, _, _| {},
                            ),
                        };
                        if held {
                            behind.insert(key.clone());
                        }
                    }
                }
                Err(error) => {
                    if let Some(entry) = entries.get_mut(&key)
                        && entry.fail_round(
                            next_subscriber,
                            &HubMessage::from_error(&error),
                            |id| {
                                if let Some(deliveries) = deliveries.as_mut() {
                                    deliveries.report(id, Delivery::Ended, 0, 0);
                                }
                            },
                        )
                    {
                        behind.insert(key.clone());
                    }
                }
            }
        }
        entries.retain(|_, entry| {
            entry.subscribers.retain(|subscriber| {
                if subscriber.tx.is_closed() {
                    if let Some(deliveries) = deliveries.as_mut() {
                        deliveries.report(subscriber.id, Delivery::Ended, 0, 0);
                    }
                    false
                } else {
                    true
                }
            });
            !entry.subscribers.is_empty()
        });
        drop(entries);
        for key in behind {
            self.catch_up(key);
        }
    }

    /// End every stream with an error.
    async fn fail_all(&self, error: &NodeError) {
        let message = HubMessage::from_error(error);
        for (_, entry) in self.entries.lock().await.drain() {
            entry.fail(&message);
        }
    }

    /// Live watch keys, for tests and metrics.
    pub async fn keys(&self) -> usize {
        self.entries.lock().await.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    mod frames;

    #[test]
    fn refresh_forward_uses_503_only_for_leader_routing() {
        let cases = [
            (NodeError::Forward { leader: None }, 503),
            (
                NodeError::application(flower_sdk::fail("forward", "application decision")),
                422,
            ),
            (
                NodeError::Failure {
                    code: "forward".into(),
                    message: "host failure".into(),
                },
                500,
            ),
        ];
        for (error, expected) in cases {
            let HubMessage::Error { status, code, .. } = HubMessage::from_error(&error) else {
                panic!("refresh failure must end the stream");
            };
            assert_eq!(code, "forward");
            assert_eq!(status, expected, "{error}");
        }
    }

    #[test]
    fn reauthorization_host_failures_do_not_revoke_offline_access() {
        for (code, expected) in [
            (flower_engine::error::IO_FAILURE, 503),
            (flower_engine::runtime::wasm::FUEL_EXHAUSTED, 422),
            (flower_engine::auth::UNAUTHORIZED, 403),
            (flower_sdk::error::codes::UNKNOWN_METHOD, 403),
        ] {
            let HubMessage::Error { status, .. } = HubMessage::authorization_error(
                &flower_sdk::fail(code, "could not reauthorize"),
                error::SSE_LIMIT,
                true,
            ) else {
                panic!("expected an error frame");
            };
            assert_eq!(status, expected, "{code}");
        }
    }

    #[test]
    fn refresh_preserves_reserved_host_statuses_from_evaluation() {
        for (code, expected) in [
            ("partition_moving", 503),
            ("partition_moved", 503),
            ("partition_retired", 410),
            ("quorum", 503),
        ] {
            let error = NodeError::application(flower_sdk::fail(code, "read refused"));
            let HubMessage::Error { status, .. } = HubMessage::from_error(&error) else {
                panic!("a refused refresh must end the stream");
            };
            assert_eq!(status, expected, "{code}");
        }
    }

    fn event(revision: u64, value: &str) -> Arc<HubEvent> {
        event_with(revision, value, revision)
    }

    fn event_with(revision: u64, value: &str, id: u64) -> Arc<HubEvent> {
        Arc::new(HubEvent {
            clamped: false,
            incarnation: 0,
            revision,
            value: Bytes::copy_from_slice(value.as_bytes()),
            id,
            evaluated_ms: 0,
        })
    }

    fn observed() -> Observed {
        Observed {
            grant_until_ms: None,
            certificate: Arc::new(Certificate::default()),
            revision: 0,
            chain: None,
            code: CodeVersion::default(),
            evaluated_ms: 0,
            keys: 0,
        }
    }

    fn entry(subscribers: Vec<Subscriber>) -> Entry {
        Entry {
            spec: Spec {
                db: b"db".to_vec(),
                module: "app".to_string(),
                name: "me".to_string(),
                args: Arc::new(Value::Null),
                options: CallOptions::default(),
            },
            last: None,
            observed: None,
            subscribers,
        }
    }

    fn subscriber(id: u64, authorized_at: u64) -> (Subscriber, mpsc::Receiver<HubMessage>) {
        let (tx, rx) = mpsc::channel(DEFAULT_QUEUE_EVENTS);
        let last = event(1, "a");
        let subscriber = Subscriber {
            id,
            tx,
            terminal: None,
            grant_until: None,
            options: Arc::new(CallOptions::default()),
            authorized_at,
            authorized_incarnation: last.incarnation,
            access: observed(),
            delivered: last.id,
            last,
            deltas: false,
            trace: None,
            _charge: Arc::new(WatchLimits::default().charge(0).unwrap()),
        };
        (subscriber, rx)
    }

    #[test]
    fn queued_catch_up_skips_only_when_evaluation_access_and_delivery_are_current() {
        let (only, _rx) = subscriber(1, 5);
        let mut entry = entry(vec![only]);
        let poll = Duration::from_secs(1);
        assert_eq!(
            entry.catch_up_mode(0, poll, |_| false),
            Some(Mode::Evaluate)
        );
        entry.publish(event(5, "b"), None, Some(observed()));
        assert_eq!(entry.catch_up_mode(0, poll, |_| false), None);
        // A later commit or key change invalidates the queued result.
        assert_eq!(entry.catch_up_mode(0, poll, |_| true), Some(Mode::Evaluate));
        // Fresh evaluation with stale authorization still reauthorizes.
        entry.subscribers[0].access.keys = 7;
        assert_eq!(
            entry.catch_up_mode(0, poll, |observed| observed.keys == 7),
            Some(Mode::Reauthorize)
        );
        // A late subscriber whose delivery was held still needs a round.
        let (late, _late_rx) = subscriber(2, 3);
        entry.subscribers.push(late);
        assert_eq!(
            entry.catch_up_mode(0, poll, |_| false),
            Some(Mode::Evaluate)
        );
    }

    #[test]
    fn deliveries_wait_for_a_decision_at_their_revision() {
        let (current, mut current_rx) = subscriber(1, 5);
        let (joined, mut joined_rx) = subscriber(2, 3);
        let mut entry = entry(vec![current, joined]);
        // Revision 5 was decided for the first subscriber only: the one
        // authorized at 3 is held back, and the hub must run a round.
        assert!(entry.publish(event(5, "b"), None, None));
        assert_eq!(
            current_rx.try_recv().unwrap(),
            HubMessage::Snapshot((*event(5, "b")).clone())
        );
        assert!(joined_rx.try_recv().is_err());
        // Once decided at 5, it receives the value the entry already
        // published, though the entry's own last value is the same.
        entry.subscribers[1].authorized_at = 5;
        assert!(!entry.publish(event(5, "b"), None, None));
        assert_eq!(
            joined_rx.try_recv().unwrap(),
            HubMessage::Snapshot((*event(5, "b")).clone())
        );
        assert!(current_rx.try_recv().is_err());
    }

    #[test]
    fn deliveries_never_repeat_or_go_backwards() {
        let (only, mut rx) = subscriber(1, 9);
        let mut entry = entry(vec![only]);
        assert!(!entry.publish(event(4, "b"), None, None));
        assert!(rx.try_recv().is_ok());
        // Same value at a newer revision: nothing to send.
        assert!(!entry.publish(event(6, "b"), None, None));
        assert!(rx.try_recv().is_err());
        // Older revisions never send.
        assert!(!entry.publish(event(5, "c"), None, None));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn a_key_change_can_publish_within_one_clock_millisecond_at_the_same_revision() {
        let (mut only, mut rx) = subscriber(0, 1);
        only.last = event_with(1, "old", 10);
        let mut entry = entry(vec![only]);
        entry.last = Some(entry.subscribers[0].last.clone());
        // Key rotations move the key catalog without advancing either the
        // database revision or necessarily the wall clock.
        let changed = event_with(1, "new", 11);
        assert!(!entry.publish(changed.clone(), None, None));
        assert_eq!(
            rx.try_recv().unwrap(),
            HubMessage::Snapshot((*changed).clone())
        );
    }

    #[test]
    fn publishing_reports_how_each_delivery_ended() {
        let (sends, _sends_rx) = subscriber(1, 9);
        let (holds, _holds_rx) = subscriber(2, 9);
        let (gone, gone_rx) = subscriber(3, 9);
        let (late, _late_rx) = subscriber(4, 3);
        drop(gone_rx);
        let mut entry = entry(vec![sends, holds, gone, late]);
        // The second subscriber already holds the value.
        entry.subscribers[1].last = event(2, "b");
        let mut reported = Vec::new();
        let held = entry.publish_reporting(
            event(4, "b"),
            None,
            None,
            u64::MAX,
            &mut |id, outcome, bytes| {
                reported.push((id, outcome, bytes));
            },
        );
        // The one decided before the revision is held back, unreported.
        assert!(held);
        assert_eq!(
            reported,
            [
                (1, Delivery::Delivered, 1),
                (2, Delivery::Unchanged, 0),
                (3, Delivery::Ended, 0),
            ]
        );
    }

    #[test]
    fn only_a_live_delta_subscriber_holding_the_base_pins_it_for_the_round() {
        let (snapshot, _rx) = subscriber(1, 2);
        let mut entry = entry(vec![snapshot]);
        entry.last = Some(event(1, "a"));
        let key = QueryKey::new(b"db", "app", "me", &Value::Null, true, None).unwrap();
        assert!(Round::new(Mode::Evaluate, &key, &entry).previous.is_none());
        let (mut deltas, delta_rx) = subscriber(2, 2);
        deltas.deltas = true;
        entry.subscribers.push(deltas);
        assert!(Round::new(Mode::Evaluate, &key, &entry).previous.is_some());
        assert!(
            Round::new(Mode::Reauthorize, &key, &entry)
                .previous
                .is_none()
        );
        entry.last = Some(event(2, "b"));
        assert!(Round::new(Mode::Evaluate, &key, &entry).previous.is_none());
        entry.last = Some(event(1, "a"));
        drop(delta_rx);
        assert!(Round::new(Mode::Evaluate, &key, &entry).previous.is_none());
    }

    #[test]
    fn a_late_subscriber_waits_for_its_clock_decision_at_the_same_revision() {
        let (only, mut rx) = subscriber(1, 5);
        let mut entry = entry(vec![only]);
        let next = Arc::new(HubEvent {
            evaluated_ms: 10,
            ..(*event(5, "b")).clone()
        });
        assert!(entry.publish(next.clone(), None, None));
        assert!(rx.try_recv().is_err());
        entry.subscribers[0].access.evaluated_ms = 10;
        assert!(!entry.publish(next, None, None));
        assert!(matches!(rx.try_recv(), Ok(HubMessage::Snapshot(_))));
    }

    #[test]
    fn equal_revision_and_clock_do_not_authorize_another_rounds_frame_for_a_late_join() {
        let (current, mut current_rx) = subscriber(0, 2);
        let (mut joined, mut joined_rx) = subscriber(1, 2);
        joined.last = event_with(2, "joined after rotation", 10);
        let mut entry = entry(vec![current, joined]);
        let old_view = event_with(2, "before rotation", 11);
        assert!(entry.publish_reporting(old_view.clone(), None, None, 1, &mut |_, _, _| {}));
        assert_eq!(
            current_rx.try_recv().unwrap(),
            HubMessage::Snapshot((*old_view).clone())
        );
        assert!(joined_rx.try_recv().is_err());
        let current_view = event_with(2, "joined after rotation", 12);
        assert!(!entry.publish(current_view.clone(), None, None));
        assert_eq!(
            current_rx.try_recv().unwrap(),
            HubMessage::Snapshot((*current_view).clone())
        );
        assert!(joined_rx.try_recv().is_err());
    }

    #[test]
    fn history_replacement_requires_a_fresh_decision_and_a_full_value() {
        let (mut only, mut rx) = subscriber(1, 100);
        only.last = Arc::new(HubEvent {
            incarnation: 7,
            ..(*event(100, "same")).clone()
        });
        only.authorized_incarnation = 7;
        only.deltas = true;
        let mut entry = entry(vec![only]);
        entry.last = Some(entry.subscribers[0].last.clone());
        let next = Arc::new(HubEvent {
            incarnation: 9,
            ..(*event(2, "same")).clone()
        });
        assert!(entry.publish(next.clone(), None, None));
        assert!(
            rx.try_recv().is_err(),
            "an old history's decision cannot authorize the next history"
        );
        entry.subscribers[0].authorized_incarnation = 9;
        entry.subscribers[0].authorized_at = 2;
        assert!(!entry.publish(next, None, None));
        let Ok(HubMessage::Snapshot(frame)) = rx.try_recv() else {
            panic!("expected full reset snapshot")
        };
        assert_eq!((frame.revision, frame.incarnation), (2, 9));
    }

    #[test]
    fn a_failed_refresh_barrier_cannot_end_a_later_successful_registration() {
        let (captured, mut captured_rx) = subscriber(0, 3);
        let (mut joined, mut late_rx) = subscriber(1, 3);
        joined.last = event_with(3, "new registration", 10);
        let shared = captured.last.clone();
        let mut entry = entry(vec![captured, joined]);
        entry.last = Some(shared);
        entry.observed = Some(observed());
        let error = HubMessage::from_error(&NodeError::Forward { leader: None });
        let mut ended = Vec::new();
        assert!(entry.fail_round(1, &error, |id| ended.push(id)));
        assert_eq!(ended, [0]);
        assert_eq!(captured_rx.try_recv().unwrap(), error);
        assert!(matches!(
            late_rx.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        let poll = Duration::from_secs(1);
        assert_eq!(
            entry.catch_up_mode(0, poll, |_| false),
            Some(Mode::Evaluate)
        );
        let next = event_with(3, "after recovery", 11);
        assert!(!entry.publish(next.clone(), None, Some(observed())));
        assert_eq!(
            late_rx.try_recv().unwrap(),
            HubMessage::Snapshot((*next).clone())
        );
        assert_eq!(entry.catch_up_mode(0, poll, |_| false), None);
    }

    #[tokio::test]
    async fn revoked_pages_discard_pending_snapshots_and_the_unread_initial_frame() {
        use futures_util::StreamExt;

        let (mut only, receiver) = subscriber(1, u64::MAX);
        let (terminal, signal) = oneshot::channel();
        only.terminal = Some(terminal);
        let mut stream = DeliveryStream {
            registration: None,
            receiver,
            terminal: Some(signal),
            grant_until: None,
            first: None,
            _charge: None,
        }
        .with_initial((*only.last).clone());
        let mut entry = entry(vec![only]);
        entry.publish(event(2, "visible before revocation"), None, None);
        let refusal = HubMessage::authorization_error(
            &flower_sdk::fail("unauthorized", "session ended"),
            error::SSE_LIMIT,
            true,
        );
        entry.fail(&refusal);
        assert_eq!(stream.next().await, Some(refusal));
        assert_eq!(stream.next().await, None);
    }

    #[tokio::test]
    async fn an_expired_grant_discards_queued_pages_before_a_delayed_refresh_finishes() {
        use futures_util::StreamExt as _;

        for first in [true, false] {
            let (mut only, receiver) = subscriber(0, 3);
            let (terminal, signal) = oneshot::channel();
            let until = Arc::new(AtomicU64::new(u64::MAX));
            only.terminal = Some(terminal);
            only.grant_until = Some(until.clone());
            let mut stream = DeliveryStream {
                receiver,
                terminal: Some(signal),
                grant_until: Some(until.clone()),
                first: first.then(|| HubMessage::Snapshot((*only.last).clone())),
                registration: None,
                _charge: None,
            };
            let mut entry = entry(vec![only]);
            entry.publish(event(2, "visible before the grant ended"), None, None);
            until.store(now_ms(), Ordering::Release);
            assert!(matches!(
                stream.next().await,
                Some(HubMessage::Error { status: 503, code, details: None, .. }) if code == PAGE_RESYNC
            ));
            assert_eq!(stream.next().await, None);
        }
    }

    #[tokio::test]
    async fn a_contraction_ends_at_handoff_or_resynchronizes_an_obsolete_pending_page() {
        use futures_util::StreamExt as _;

        for change_before_handoff in [false, true] {
            let (mut only, receiver) = subscriber(0, 3);
            let (terminal, signal) = oneshot::channel();
            only.terminal = Some(terminal);
            only.deltas = true;
            let mut stream = DeliveryStream {
                receiver,
                terminal: Some(signal),
                grant_until: None,
                first: None,
                registration: None,
                _charge: None,
            };
            let mut entry = entry(vec![only]);
            let contracted = Arc::new(HubEvent {
                clamped: true,
                ..(*event(2, "contracted")).clone()
            });
            entry.publish(contracted.clone(), None, None);
            if change_before_handoff {
                entry.publish(event(3, "new page"), None, None);
                assert!(matches!(
                    stream.next().await,
                    Some(HubMessage::Error { status: 503, .. })
                ));
            } else {
                assert_eq!(
                    stream.next().await,
                    Some(HubMessage::Snapshot((*contracted).clone()))
                );
            }
            assert_eq!(stream.next().await, None);
        }
    }

    #[tokio::test]
    async fn a_replaced_history_discards_unread_numbered_frames_and_reopens() {
        use futures_util::StreamExt as _;

        let (mut only, receiver) = subscriber(0, 3);
        let (terminal, signal) = oneshot::channel();
        only.terminal = Some(terminal);
        only.last = Arc::new(HubEvent {
            incarnation: 7,
            ..(*event(1, "old")).clone()
        });
        let mut stream = DeliveryStream {
            receiver,
            terminal: Some(signal),
            grant_until: None,
            first: None,
            registration: None,
            _charge: None,
        }
        .with_initial((*only.last).clone());
        only.authorized_incarnation = 7;
        let mut entry = entry(vec![only]);
        entry.publish(
            Arc::new(HubEvent {
                incarnation: 7,
                ..(*event(2, "old update")).clone()
            }),
            None,
            None,
        );
        entry.subscribers[0].authorized_incarnation = 8;
        entry.publish(
            Arc::new(HubEvent {
                incarnation: 8,
                ..(*event(1, "new")).clone()
            }),
            None,
            None,
        );
        assert!(
            matches!(stream.next().await, Some(HubMessage::Error { status: 503, code, .. }) if code == PAGE_RESYNC)
        );
        assert_eq!(stream.next().await, None);
    }

    #[test]
    fn terminal_refusal_fits_after_every_available_data_slot_is_occupied() {
        let (mut only, mut rx) = subscriber(1, u64::MAX);
        let (terminal, mut signal) = oneshot::channel();
        only.terminal = Some(terminal);
        let mut entry = entry(vec![only]);
        for sequence in 0..DEFAULT_QUEUE_EVENTS {
            entry.publish(
                event(2 + sequence as u64, &sequence.to_string()),
                None,
                None,
            );
        }
        assert_eq!(rx.len(), DEFAULT_QUEUE_EVENTS);
        let refused = HubMessage::authorization_error(
            &flower_sdk::fail("unauthorized", "session ended"),
            error::SSE_LIMIT,
            true,
        );
        entry.fail(&refused);
        for _ in 0..DEFAULT_QUEUE_EVENTS {
            assert!(matches!(rx.try_recv(), Ok(HubMessage::Snapshot(_))));
        }
        assert_eq!(signal.try_recv().unwrap(), refused);
        assert!(matches!(
            rx.try_recv(),
            Err(mpsc::error::TryRecvError::Disconnected)
        ));
    }

    #[test]
    fn a_large_wire_base_can_outweigh_body_savings() {
        assert!(patch_fits(99, 100, 1));
        assert!(!patch_fits(99, 100, u64::MAX));
        assert!(patch_fits(70, 100, u64::MAX));
    }

    #[test]
    fn deltas_go_only_to_subscribers_holding_their_base() {
        let (mut wants, mut wants_rx) = subscriber(1, 9);
        wants.deltas = true;
        let (mut stale, mut stale_rx) = subscriber(2, 9);
        stale.deltas = true;
        stale.last = event_with(1, "z", 7);
        stale.delivered = 7;
        let (whole, mut whole_rx) = subscriber(3, 9);
        let mut entry = entry(vec![wants, stale, whole]);
        let delta = Delta {
            from: 1,
            patch: "[]".into(),
        };
        assert!(!entry.publish(event_with(2, "b", 20), Some(&delta), None));
        // Holds the base and asked: a delta naming the identity it holds.
        assert_eq!(
            wants_rx.try_recv().unwrap(),
            HubMessage::Delta(HubDelta {
                revision: 2,
                id: 20,
                base: 1,
                patch: "[]".into(),
            })
        );
        // Holds another value: the whole value. Never asked: the same.
        assert!(matches!(
            stale_rx.try_recv().unwrap(),
            HubMessage::Snapshot(_)
        ));
        assert!(matches!(
            whole_rx.try_recv().unwrap(),
            HubMessage::Snapshot(_)
        ));
        // A value equal to what a stream holds moves it on silently, and
        // the next delta still names the identity the stream carried.
        assert!(!entry.publish(event_with(3, "b", 30), None, None));
        let next = Delta {
            from: 30,
            patch: "[1]".into(),
        };
        assert!(!entry.publish(event_with(4, "c", 40), Some(&next), None));
        assert_eq!(
            wants_rx.try_recv().unwrap(),
            HubMessage::Delta(HubDelta {
                revision: 4,
                id: 40,
                base: 20,
                patch: "[1]".into(),
            })
        );
    }

    #[test]
    fn delta_targets_literal_json_fields() {
        let before = r#"{"metadata":{"$serde_json::private::RawValue":"null"},"title":"a long enough title to prefer a delta over a snapshot"}"#;
        let after = before.replace("null", "42");
        let delta = delta(&event_with(1, before, 5), after.as_bytes()).unwrap();
        assert_eq!(
            &*delta.patch,
            r#"[{"op":"replace","path":"/metadata/$serde_json::private::RawValue","value":"42"}]"#
        );
    }

    #[test]
    fn deltas_preserve_both_zero_signs_when_other_members_change() {
        #[derive(serde::Deserialize)]
        struct Replacement<'a> {
            op: &'a str,
            path: &'a str,
            value: f64,
        }

        let padding = "p".repeat(300);
        let document =
            |zero, field| format!(r#"{{"items":[{zero}],"pad":"{padding}","x":{field}}}"#);
        for (old, new, field) in [
            ("-0", "0", r#"{"$serde_json::private::Number":"2"}"#),
            ("0", "-0", r#"{"$serde_json::private::RawValue":"2"}"#),
        ] {
            let previous = event_with(1, &document(old, field), 7);
            let next = document(new, "2");
            let patch = delta(&previous, next.as_bytes()).expect("small patch");
            let ops: Vec<Replacement> = serde_json::from_str(&patch.patch).unwrap();
            let replacements: std::collections::BTreeMap<_, _> = ops
                .iter()
                .map(|op| {
                    assert_eq!(op.op, "replace");
                    (op.path, op.value.to_bits())
                })
                .collect();
            assert_eq!(
                replacements.get("/items/0"),
                Some(&new.parse::<f64>().unwrap().to_bits())
            );
            assert_eq!(replacements.get("/x"), Some(&2f64.to_bits()));
        }
    }

    #[test]
    fn deltas_are_patches_smaller_than_the_value() {
        let previous = event_with(1, r#"{"items":[1,2,3],"title":"a long enough title"}"#, 5);
        let next = br#"{"items":[1,2,3,4],"title":"a long enough title"}"#;
        let delta = delta(&previous, next).unwrap();
        assert_eq!(delta.from, 5);
        assert_eq!(
            &*delta.patch,
            r#"[{"op":"add","path":"/items/3","value":4}]"#
        );
        // A patch no smaller than the value itself is not worth sending.
        assert!(super::delta(&event_with(1, "1", 1), b"2").is_none());
        assert!(super::delta(&previous, &previous.value).is_none());
    }
}
