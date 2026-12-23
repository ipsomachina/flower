//! One pull per page, including over SSE. A live subscription retains
//! only a bounded request, cursor and coalescing wake bit. No reader,
//! database snapshot or page queue survives a network wait.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, header};
use axum::response::{IntoResponse, Response, Sse, sse::Event};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD as BASE64};
use flower_cluster::{
    admission::{Class, input_bytes},
    node::{Node, NodeError},
};
use flower_crypto::aead;
use flower_engine::engine::{
    CallOptions,
    projection::{Cursor, Route},
};
use flower_engine::query_cache::CodeVersion;
use flower_protocol::projection::{Page, Reply, Request, Reset, VERSION};
use flower_sdk::Value;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use zeroize::Zeroizing;

use crate::api::{ApiError, AppState};
use crate::telemetry::TimedJson;

pub(crate) const PATH: &str = "/v1/projection";
pub(crate) const BODY_LIMIT: usize = 32 << 10;
const MAX_CURSOR: usize = 8192;
const REFRESH: Duration = Duration::from_secs(15);

pub struct Service {
    key: Zeroizing<[u8; 32]>,
    streams: Arc<Semaphore>,
    pulls: Arc<Semaphore>,
}

impl Service {
    pub fn new(key: [u8; 32], max_streams: u16) -> Self {
        Self {
            key: Zeroizing::new(key),
            streams: Arc::new(Semaphore::new(max_streams.into())),
            pulls: Arc::new(Semaphore::new(128)),
        }
    }

    pub(crate) fn reserve(&self, live: bool) -> Result<OwnedSemaphorePermit, ApiError> {
        let slots = if live { &self.streams } else { &self.pulls };
        slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| ApiError::Overloaded {
                message: "projection response limit".into(),
                retry_after_ms: 1000,
            })
    }

    fn open(&self, cursor: &str) -> Option<Cursor> {
        if cursor.len() > MAX_CURSOR {
            return None;
        }
        let bytes = BASE64.decode(cursor).ok()?;
        let (VERSION, payload) = aead::open(&self.key, &bytes).ok()? else {
            return None;
        };
        postcard::from_bytes(&payload).ok()
    }

    fn seal(&self, cursor: &Cursor) -> Result<String, NodeError> {
        let bytes = postcard::to_allocvec(cursor).expect("serializable projection cursor");
        let sealed = aead::seal(&self.key, VERSION, &aead::random_nonce(), &bytes)
            .map_err(|e| NodeError::Fatal(e.to_string()))?;
        Ok(BASE64.encode(sealed))
    }
}

// Keep a pull permit until the transport releases the last body byte.
struct PageBytes {
    bytes: Vec<u8>,
    _permit: OwnedSemaphorePermit,
}

pub(crate) fn pull_body(bytes: Vec<u8>, permit: OwnedSemaphorePermit) -> Bytes {
    Bytes::from_owner(PageBytes {
        bytes,
        _permit: permit,
    })
}

impl AsRef<[u8]> for PageBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

type Buckets = HashMap<Route, watch::Sender<()>>;
type Databases = HashMap<Vec<u8>, (CodeVersion, Buckets)>;

pub(crate) struct Listeners {
    databases: Mutex<Option<Databases>>,
}

impl Default for Listeners {
    fn default() -> Self {
        Self {
            databases: Mutex::new(Some(HashMap::new())),
        }
    }
}

impl Listeners {
    fn lock(&self) -> std::sync::MutexGuard<'_, Option<Databases>> {
        self.databases
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn wake(&self, node: &Node, commit: Option<(&[u8], u64, &CodeVersion)>) {
        let mut databases = self.lock();
        let Some(databases) = databases.as_mut() else {
            return;
        };
        let Some((db, revision, code)) = commit else {
            // The notice channel overflowed. Any database could have changed.
            for (_, buckets) in databases.values() {
                wake_all(buckets);
            }
            return;
        };
        let Some((seen, buckets)) = databases.get_mut(db) else {
            return;
        };
        // Deployments can reuse the previous data revision.
        if seen == code
            && node.reader().projection_routes(db, revision, |route| {
                if let Some(tx) = buckets.get(&route) {
                    tx.send_replace(());
                }
            })
        {
            return;
        }
        seen.clone_from(code);
        wake_all(buckets);
    }

    pub(crate) fn close(&self) {
        self.lock().take();
    }

    fn subscribe(
        &self,
        db: &[u8],
        code: &CodeVersion,
        route: Route,
    ) -> Result<watch::Receiver<()>, ApiError> {
        let mut databases = self.lock();
        let (_, buckets) = databases
            .as_mut()
            .ok_or_else(|| ApiError::Unavailable("group stopped".into()))?
            .entry(db.to_vec())
            .or_insert_with(|| (code.clone(), Buckets::new()));
        Ok(buckets
            .entry(route)
            .or_insert_with(|| watch::channel(()).0)
            .subscribe())
    }
}

fn wake_all(buckets: &Buckets) {
    for tx in buckets.values() {
        tx.send_replace(());
    }
}

struct Feed {
    call: Arc<Call>,
    listeners: Arc<Listeners>,
    route: Route,
    wake: Option<watch::Receiver<()>>,
    _permit: OwnedSemaphorePermit,
    cursor: String,
    wait: bool,
}

impl Drop for Feed {
    fn drop(&mut self) {
        let mut databases = self.listeners.lock();
        let Some(databases) = databases.as_mut() else {
            return;
        };
        let db = self.call.request.call.db.as_bytes();
        let Some((_, buckets)) = databases.get_mut(db) else {
            return;
        };
        self.wake.take();
        if buckets
            .get(&self.route)
            .is_some_and(|tx| tx.receiver_count() == 0)
        {
            buckets.remove(&self.route);
            if buckets.is_empty() {
                databases.remove(db);
            }
        }
    }
}

struct Call {
    // A stalled response must not keep a retired group or its store alive.
    node: Weak<Node>,
    service: Arc<Service>,
    request: Request,
    args: Value,
    options: CallOptions,
}

impl Call {
    async fn page(
        self: &Arc<Self>,
        base: Option<String>,
        class: Class,
    ) -> Result<(Reply, Option<(Route, CodeVersion)>), ApiError> {
        let node = self
            .node
            .upgrade()
            .ok_or_else(|| ApiError::Unavailable("group stopped".into()))?;
        let call = &self.request.call;
        let db = call.db.as_bytes();
        // A live refresh already holds its inputs under the stream cap.
        let bytes = if class == Class::Refresh {
            0
        } else {
            db.len()
                + call.module.len()
                + call.name.len()
                + base.as_ref().map_or(0, String::len)
                + input_bytes(&self.args)
                + self.options.credentials.as_ref().map_or(0, input_bytes)
                + self.options.principal.as_ref().map_or(0, |p| {
                    p.subject.len()
                        + p.tenant.as_ref().map_or(0, String::len)
                        + p.claims.as_ref().map_or(0, input_bytes)
                })
        };
        // A group waiting for quorum must not occupy a worker shared
        // with healthy groups. Account for the inputs while it waits.
        let inputs = (bytes != 0)
            .then(|| node.admission().lease(class, bytes))
            .transpose()
            .map_err(|e| ApiError::node(e.into()))?;
        if node.incarnation() == 0 {
            node.establish_incarnation().await.map_err(ApiError::node)?;
        }
        node.read_barrier().await.map_err(ApiError::node)?;
        let permit = node
            .admission()
            .acquire(class, db, 0)
            .await
            .map_err(|e| ApiError::node(e.into()))?;
        let group = node.group().to_string();
        let call = self.clone();
        node.with_reader(move |reader| {
            let _permits = (inputs, permit);
            let cursor = match &base {
                Some(token) => match call.service.open(token) {
                    Some(cursor) => Some(cursor),
                    None => return Ok((Reset::Invalid.into(), None)),
                },
                None => None,
            };
            let view = reader.view().map_err(NodeError::failure)?;
            let result = view
                .projection(&group, &call.request, &call.args, &call.options, cursor)
                .map_err(NodeError::failure)?;
            let code = (class == Class::Query && call.request.live)
                .then(|| view.code_version(call.request.call.db.as_bytes()));
            drop(view);
            let batch = match result {
                Ok(batch) => batch,
                Err(reason) => return Ok((reason.into(), None)),
            };
            let cursor = call.service.seal(&batch.cursor)?;
            if cursor.len() > MAX_CURSOR {
                return Ok((Reset::Retry.into(), None));
            }
            let page = Page {
                version: VERSION,
                kind: batch.kind,
                base,
                cursor,
                revision: flower_protocol::Revision(batch.revision),
                history: flower_protocol::WatchHistory {
                    group,
                    incarnation: flower_protocol::Incarnation(batch.incarnation),
                },
                complete: batch.complete,
                changes: batch.changes,
                examined: batch.examined,
            };
            Ok((Reply::Page(page), code.map(|code| (batch.route, code))))
        })
        .await
        .map_err(ApiError::node)
    }
}

impl Feed {
    async fn next(mut self) -> Option<(Event, Option<Self>)> {
        let wake = self.wake.as_mut()?;
        if self.wait
            && matches!(
                tokio::time::timeout(REFRESH, wake.changed()).await,
                Ok(Err(_))
            )
        {
            return None;
        }
        // An unseen wake can race the hub closing, even during bootstrap.
        wake.has_changed().ok()?;
        // Finish a requested page even if the socket stops polling midway.
        // Dropping the body aborts the task, including any admission wait.
        let mut read = tokio::task::JoinSet::new();
        read.spawn(self.refresh());
        read.join_next().await?.ok()?
    }

    async fn refresh(mut self) -> Option<(Event, Option<Self>)> {
        // Observe shutdown without consuming wakes needed by the next page.
        let mut closed = self.wake.as_ref()?.clone();
        let base = std::mem::take(&mut self.cursor);
        let reply = match tokio::select! {
            _ = closed.wait_for(|_| false) => return None,
            result = self.call.page(Some(base), Class::Refresh) => result,
        } {
            Ok((reply, _)) => reply,
            Err(error) => {
                let status = error.into_response().status().as_u16();
                let event = Event::default()
                    .event("error")
                    .json_data(serde_json::json!({"version":VERSION,"status":status}))
                    .ok()?;
                return Some((event, None));
            }
        };
        let event = Event::default()
            .event("projection")
            .json_data(reply.wire())
            .ok()?;
        let Reply::Page(page) = reply else {
            return Some((event, None));
        };
        self.cursor = page.cursor;
        self.wait = page.complete;
        Some((event, Some(self)))
    }
}

pub(crate) async fn post(
    State(state): State<AppState>,
    headers: HeaderMap,
    TimedJson(mut request): TimedJson<Request>,
) -> Result<Response, ApiError> {
    use futures_util::stream::{self, StreamExt};

    let service = state
        .projections
        .clone()
        .ok_or_else(|| ApiError::Unavailable("projections disabled".into()))?;
    request
        .page_limit()
        .map_err(|msg| ApiError::BadRequest(msg.into()))?;
    if request.live && headers.contains_key(crate::forward::FORWARDED_BY) {
        return Err(ApiError::Unavailable(
            "subscribe on a member hosting this group".into(),
        ));
    }
    let base = request.cursor.take();
    let options = state.trust(&headers).call_options(
        request.call.principal.take().as_ref(),
        None,
        request.call.credentials.take().as_ref(),
    )?;
    let args = flower_protocol::json::from_json(&request.call.args.take())
        .map_err(ApiError::BadRequest)?;
    let live = request.live;
    let mut call = Arc::new(Call {
        node: Arc::downgrade(&state.node),
        service,
        request,
        args,
        options,
    });
    let permit = call.service.reserve(live)?;
    let (first, route) = call.page(base, Class::Query).await?;
    if !live {
        let bytes =
            serde_json::to_vec(&first.wire()).map_err(|e| ApiError::Fatal(e.to_string()))?;
        let body = pull_body(bytes, permit);
        return Ok(([(header::CONTENT_TYPE, "application/json")], body).into_response());
    }
    // Only the first evaluation runs under the subscribing request's deadline.
    Arc::get_mut(&mut call)
        .expect("first evaluation finished")
        .options
        .deadline = None;
    let event = Event::default()
        .event("projection")
        .json_data(first.wire())
        .map_err(|e| ApiError::Fatal(e.to_string()))?;
    let feed = if let (Reply::Page(page), Some((route, code))) = (first, route) {
        let listeners = state.hub.projections.get_or_init(Arc::default).clone();
        let db = call.request.call.db.clone();
        let mut feed = Feed {
            wake: Some(listeners.subscribe(db.as_bytes(), &code, route)?),
            call,
            listeners,
            route,
            _permit: permit,
            cursor: page.cursor,
            wait: false,
        };
        // Register before checking for writes or deployments racing the first read.
        feed.wait = page.complete
            && state
                .node
                .with_reader(move |r| {
                    let db = db.as_bytes();
                    Ok(r.code_version(db) == code
                        && r.revision(db).map_err(NodeError::failure)? == page.revision.0)
                })
                .await
                .map_err(ApiError::node)?;
        Some(feed)
    } else {
        None
    };
    let rest = stream::unfold(feed, |feed| async move { feed?.next().await });
    let events = stream::iter([event])
        .chain(rest)
        .map(Ok::<_, std::convert::Infallible>);
    Ok(Sse::new(events).into_response())
}
