//! Leader forwarding and routing headers.
//!
//! A client may call any member. A request only the leader can serve
//! (writes, queue and timer operations, deployments, membership) that
//! reaches a follower answers there with a forward; this layer then
//! sends the request as it arrived to the leader over the member
//! channel ([`flower_cluster::peer`]) and relays the leader's answer.
//! The leader runs it through its own API, as if the client had called
//! it: same credential checks, admission and idempotency. A forwarded
//! request carries [`FORWARDED_BY`] and is never forwarded again, so a
//! stale route fails instead of looping; the sending member then tries
//! the next leader within its budget (see [`Node::forward`]). A forward
//! reaches the client only when no leader could be reached in time.
//!
//! Every response through this layer names the leader's advertised API
//! URL in [`LEADER_URL`] when this member knows it, so clients routing
//! by leader send their writes there directly.
//!
//! The layer runs after the credential checks of its routes, so an
//! unauthenticated request is refused before its body is buffered.

use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use flower_cluster::admission::{Class, Lease, Overload, REQUEST_OVERHEAD};
use flower_cluster::deadline::{self, TIMEOUT_HEADER};
use flower_cluster::node::{Node, NodeError};
use flower_cluster::peer::{
    BoxFuture, ForwardedRequest, ForwardedResponse, Forwarder, MemberError,
};
use tower::ServiceExt;

use crate::api::{ApiError, AppState};

/// Request header on forwarded requests: the sending member's ID.
pub const FORWARDED_BY: &str = "x-flower-forwarded-by";
/// Response header: the leader's advertised API URL, when known.
pub const LEADER_URL: &str = "x-flower-leader-url";
/// Request header: the most staleness a replica-local query may be
/// answered with, in whole milliseconds.
pub const MAX_STALENESS: &str = "x-flower-max-staleness-ms";
/// Response header on replica-local query answers: how stale the
/// serving replica's state may have been, in milliseconds, or
/// `unknown`.
pub const STALENESS: &str = "x-flower-staleness-ms";

/// The request headers a forwarded request carries.
const REQUEST_HEADERS: [&str; 6] = [
    "x-flower-page-explain",
    "authorization",
    "content-type",
    "accept",
    MAX_STALENESS,
    flower_protocol::AT_LEAST_HEADER,
];
/// The response headers relayed from the leader.
const RESPONSE_HEADERS: [&str; 12] = [
    crate::protocol::VERSION_HEADER,
    "cache-control",
    flower_protocol::AT_LEAST_HEADER,
    flower_protocol::TOKEN_HEADER,
    flower_protocol::CONSISTENCY_HEADER,
    "content-type",
    "retry-after",
    STALENESS,
    crate::telemetry::SERVER_TIMING,
    LEADER_URL,
    crate::groups::GROUP_HEADER,
    crate::groups::EPOCH_HEADER,
];

/// Marks a response that says this member does not lead, so this layer
/// forwards the request (see [`ApiError`]).
#[derive(Clone, Copy, Debug)]
pub(crate) struct NotLeader {
    /// The leader this member knows, if any.
    pub(crate) leader: Option<u64>,
}

/// Run each request under the client deadline its
/// [`TIMEOUT_HEADER`] states (see [`flower_cluster::deadline`]): 400
/// for a malformed one.
pub(crate) async fn deadline(request: Request, next: Next) -> Response {
    let Some(value) = request.headers().get(TIMEOUT_HEADER) else {
        return next.run(request).await;
    };
    let Some(budget) = value.to_str().ok().and_then(deadline::parse) else {
        return ApiError::BadRequest(format!(
            "{TIMEOUT_HEADER} must be a whole number of milliseconds"
        ))
        .into_response();
    };
    // A local group router can run inside an already timed dispatch.
    let at = deadline::bounded(budget);
    deadline::scoped(Some(at), next.run(request)).await
}

/// Forward requests this member answered with a forward, and name the
/// leader's API URL on every response.
pub(crate) async fn layer(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let (parts, body) = request.into_parts();
    let received = buffer(&state, &parts, body);
    let (bytes, _lease) = match crate::telemetry::http_stage("body_receive", received).await {
        Ok(buffered) => buffered,
        Err(refused) => return *refused,
    };
    // A forwarding header prevents another hop. It cannot waive this
    // member's body size or admission checks, even on a direct request.
    if parts.headers.contains_key(FORWARDED_BY) {
        let mut response = next
            .run(Request::from_parts(parts, Body::from(bytes)))
            .await;
        // A peer RPC carries a single reply. Collecting a live stream
        // would wait forever. Keep ordinary failures (including moves)
        // so the dispatcher can still retry against the current owner.
        if response
            .headers()
            .get(axum::http::header::CONTENT_TYPE)
            .is_some_and(|value| value == "text/event-stream")
        {
            response = ApiError::Unavailable(
                "Open the event stream directly on a member of its group".to_string(),
            )
            .into_response();
        }
        return name_leader(&state.node, response);
    }
    // Kept for a forward: the body is shared, not copied.
    let page = parts.uri.path() == "/v1/page";
    let page_stream = parts.uri.path() == "/v1/watch-page";
    let method = parts.method.to_string();
    let path = parts
        .uri
        .path_and_query()
        .map_or_else(|| parts.uri.path().to_string(), ToString::to_string);
    let headers: Vec<(String, String)> = REQUEST_HEADERS
        .iter()
        .filter_map(|name| {
            let value = parts.headers.get(*name)?.to_str().ok()?;
            Some((name.to_string(), value.to_string()))
        })
        .chain([(FORWARDED_BY.to_string(), state.node.id().to_string())])
        .collect();
    let response = next
        .run(Request::from_parts(parts, Body::from(bytes.clone())))
        .await;
    let forwardable = !page_stream && response.extensions().get::<NotLeader>().is_some();
    let response = match std::str::from_utf8(&bytes) {
        Ok(body) if forwardable => {
            let mut headers = headers;
            // What is left of the client's deadline goes with the
            // request, so the leader holds it too.
            if let Some(left) = deadline::remaining() {
                let ms = left.as_millis().max(1);
                headers.push((TIMEOUT_HEADER.to_string(), ms.to_string()));
            }
            crate::telemetry::inject(&mut headers);
            let request = ForwardedRequest {
                method,
                path,
                headers,
                body: body.to_string(),
            };
            let started = std::time::Instant::now();
            match state.node.forward(request).await {
                Ok(forwarded) => {
                    let mut response = if page {
                        relay_with(forwarded, |status, bytes| {
                            page_reply(&state.node, status, bytes)
                        })
                    } else {
                        relay(forwarded)
                    };
                    response.extensions_mut().insert(Forwarded {
                        elapsed: started.elapsed(),
                    });
                    response
                }
                Err(NodeError::Forward { .. }) => response,
                Err(error) => ApiError::node(error).into_response(),
            }
        }
        _ => response,
    };
    name_leader(&state.node, response)
}

/// Marks a response relayed from the leader, with the round trip's
/// time, for `Server-Timing` (see [`crate::telemetry`]).
#[derive(Clone, Copy, Debug)]
pub(crate) struct Forwarded {
    /// The forward's round trip.
    pub(crate) elapsed: std::time::Duration,
}

/// Apply one body policy to direct calls, group routing and forwards.
/// A declared length is leased whole before reading, an undeclared body
/// as it arrives. Too large answers 413; no room in the budget answers
/// a retryable 503 `overloaded`.
pub(crate) async fn buffer(
    state: &AppState,
    parts: &axum::http::request::Parts,
    body: Body,
) -> Result<(axum::body::Bytes, Option<Lease>), Box<Response>> {
    use axum::body::HttpBody;
    use http_body_util::BodyExt;
    let path = parts.uri.path();
    let limit = if matches!(path, "/v1/deploy" | "/v1/admin/deployments") {
        state.deploy_limit
    } else {
        state.limits().call_max_bytes()
    };
    let too_large =
        || Box::new((StatusCode::PAYLOAD_TOO_LARGE, "request body too large").into_response());
    // Only the local dispatcher can mark a body as already leased. Keep
    // enforcing this group's limit if the root used a different setting.
    if parts
        .extensions
        .get::<crate::groups::Prebuffered>()
        .is_some()
    {
        return axum::body::to_bytes(body, limit)
            .await
            .map(|bytes| (bytes, None))
            .map_err(|_| too_large());
    }
    let declared = parts
        .headers
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok()?.parse::<usize>().ok())
        .unwrap_or(0);
    if declared > limit {
        return Err(too_large());
    }
    // Operator bodies draw on the control budget, so user traffic
    // filling its own cannot keep an operator out.
    let class = if matches!(path, "/v1/deploy" | "/v1/metrics")
        || path.starts_with("/v1/admin/")
        || path.starts_with("/v1/timer/")
    {
        Class::Control
    } else {
        Class::Query
    };
    let overloaded =
        |overload: Overload| Box::new(ApiError::node(NodeError::from(overload)).into_response());
    let mut lease = state
        .node
        .admission()
        .lease(
            class,
            REQUEST_OVERHEAD
                .checked_add(declared)
                .ok_or_else(too_large)?,
        )
        .map_err(overloaded)?;
    let mut leased = declared;
    let mut buffered = Vec::new();
    let mut body = body;
    let deadline = deadline::current();
    while let Some(frame) = crate::api::before_deadline(deadline, body.frame())
        .await
        .map_err(|error| Box::new(error.into_response()))?
    {
        let Ok(frame) = frame else {
            return Err(Box::new(
                (StatusCode::BAD_REQUEST, "request body failed").into_response(),
            ));
        };
        let Ok(data) = frame.into_data() else {
            continue;
        };
        let needed = buffered.len() + data.len();
        if needed > limit {
            return Err(too_large());
        }
        if needed > leased {
            lease.grow(needed - leased).map_err(overloaded)?;
            leased = needed;
        }
        if buffered.is_empty() {
            // A forwarded body is already contiguous. Keep its storage
            // instead of copying it again on the receiving member.
            if body.is_end_stream() {
                return Ok((data, Some(lease)));
            }
            buffered.reserve_exact(declared);
        }
        buffered.extend_from_slice(&data);
    }
    Ok((axum::body::Bytes::from(buffered), Some(lease)))
}

pub(crate) fn page_reply(node: &Node, status: StatusCode, body: Vec<u8>) -> Response {
    let bytes = match crate::api::pagination::page_output(node.admission(), status, body) {
        Ok(bytes) => bytes,
        Err(error) => return ApiError::node(error).into_response(),
    };
    let mut response = (status, bytes).into_response();
    if status.is_client_error() || status.is_server_error() {
        // The owner already encoded this error. Keep its output reservation alive.
        response
            .extensions_mut()
            .insert(crate::watch::error::EncodedProblem);
    }
    response
}

/// Add the leader's API URL, when known.
fn name_leader(node: &Node, mut response: Response) -> Response {
    if let Some(url) = node
        .leader_api_url()
        .and_then(|url| HeaderValue::from_str(&url).ok())
    {
        response
            .headers_mut()
            .insert(HeaderName::from_static(LEADER_URL), url);
    }
    response
}

/// The leader's answer, as the client gets it.
pub(crate) fn relay(forwarded: ForwardedResponse) -> Response {
    relay_with(forwarded, plain)
}

pub(crate) fn plain(status: StatusCode, body: Vec<u8>) -> Response {
    (status, body).into_response()
}

/// Decode refusal metadata before handing ownership to the route's output budget.
pub(crate) fn relay_with(
    forwarded: ForwardedResponse,
    render: impl FnOnce(StatusCode, Vec<u8>) -> Response,
) -> Response {
    let status = StatusCode::from_u16(forwarded.status).unwrap_or(StatusCode::BAD_GATEWAY);
    // Peer RPCs carry no response extensions. Restore the owner's refusal
    // marker for a retry through either a local follower or a remote group.
    let failure = if status == StatusCode::SERVICE_UNAVAILABLE
        && forwarded.headers.iter().all(|(name, value)| {
            !name.eq_ignore_ascii_case(crate::protocol::VERSION_HEADER) || value == "1"
        }) {
        flower_protocol::json::parse_json(&forwarded.body)
            .ok()
            .and_then(|body| {
                body["code"]
                    .as_str()
                    .map(|code| crate::api::FailureCode(code.into()))
            })
    } else {
        None
    };
    let mut response = render(status, forwarded.body);
    if let Some(failure) = failure {
        response.extensions_mut().insert(failure);
    }
    for (name, value) in forwarded.headers {
        if let (Ok(name), Ok(value)) = (
            HeaderName::try_from(name.as_str()),
            HeaderValue::from_str(&value),
        ) {
            response.headers_mut().insert(name, value);
        }
    }
    response
}

/// Runs forwarded requests through this member's API.
pub(crate) struct RouterForwarder {
    router: axum::Router,
}

impl RouterForwarder {
    /// Serve forwarded requests through `router`.
    pub(crate) fn new(router: axum::Router) -> Arc<Self> {
        Arc::new(RouterForwarder { router })
    }
}

impl Forwarder for RouterForwarder {
    fn forward(
        &self,
        request: ForwardedRequest,
    ) -> BoxFuture<Result<ForwardedResponse, MemberError>> {
        let router = self.router.clone();
        Box::pin(async move {
            let mut builder = axum::http::Request::builder()
                .method(request.method.as_str())
                .uri(request.path.as_str());
            for (name, value) in &request.headers {
                builder = builder.header(name.as_str(), value.as_str());
            }
            let request =
                builder
                    .body(Body::from(request.body))
                    .map_err(|error| MemberError::Failed {
                        code: "bad_request".to_string(),
                        message: format!("malformed forwarded request: {error}"),
                    })?;
            // Its own task, as a request arriving over the network: none
            // of the sender's task-local state (its client deadline, its
            // phase recorder) leaks in; what the request carries comes in
            // its headers.
            let response = match tokio::spawn(router.oneshot(request)).await {
                Ok(Ok(response)) => response,
                Ok(Err(never)) => match never {},
                Err(error) => {
                    return Err(MemberError::Failed {
                        code: "fatal".to_string(),
                        message: format!("forwarded request failed: {error}"),
                    });
                }
            };
            if let Some(not_leader) = response.extensions().get::<NotLeader>() {
                return Err(MemberError::NotLeader {
                    leader: not_leader.leader,
                });
            }
            let status = response.status().as_u16();
            let headers: Vec<_> = RESPONSE_HEADERS
                .iter()
                .filter_map(|name| {
                    let value = response.headers().get(*name)?.to_str().ok()?;
                    Some((name.to_string(), value.to_string()))
                })
                .collect();
            // Back on the peer task, with its own frame limit. Stop the
            // snapshot producer as soon as the reply cannot fit.
            let limit = flower_cluster::network::forwarded_body_limit(status, &headers);
            collect_response(status, headers, response.into_body(), limit).await
        })
    }
}

fn sync_too_large() -> ForwardedResponse {
    ForwardedResponse {
        status: StatusCode::BAD_GATEWAY.as_u16(),
        headers: vec![("content-type".into(), "application/json".into())],
        body: serde_json::json!({
            "ok": false,
            "code": "sync_too_large",
            "message": "Sync exceeds the peer frame limit. Contact a member of this group directly.",
        })
        .to_string()
        .into_bytes(),
    }
}

async fn collect_response(
    status: u16,
    headers: Vec<(String, String)>,
    body: Body,
    limit: Option<usize>,
) -> Result<ForwardedResponse, MemberError> {
    let Some(limit) = limit else {
        return Ok(sync_too_large());
    };
    match axum::body::to_bytes(body, limit).await {
        Ok(body) => Ok(ForwardedResponse {
            status,
            headers,
            // Reuse the collected allocation when uniquely owned.
            body: body.into(),
        }),
        Err(error)
            if limit != usize::MAX
                && std::error::Error::source(&error)
                    .is_some_and(|e| e.is::<http_body_util::LengthLimitError>()) =>
        {
            Ok(sync_too_large())
        }
        Err(error) => Err(MemberError::Failed {
            code: "render".to_string(),
            message: format!("leader response body: {error}"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_relayed_move_preserves_the_dispatchers_retry_marker() {
        for (status, version, moved) in [(503, "1", true), (422, "1", false), (503, "2", false)] {
            let reply = relay(ForwardedResponse {
                status,
                headers: vec![(crate::protocol::VERSION_HEADER.into(), version.into())],
                body: br#"{"ok":false,"code":"partition_moved"}"#.to_vec(),
            });
            let code = reply.extensions().get::<crate::api::FailureCode>();
            assert_eq!(
                code.map(|c| c.0.as_str()),
                moved.then_some("partition_moved")
            );
        }
    }

    #[tokio::test]
    async fn dispatch_and_local_serving_share_one_deadline() {
        let router = axum::Router::new()
            .fallback(|| async {
                assert_eq!(deadline::remaining(), Some(std::time::Duration::ZERO))
            })
            .layer(axum::middleware::from_fn(deadline));
        let request = Request::get("/v1/sync?since=0")
            .header(TIMEOUT_HEADER, "1000")
            .body(Body::empty())
            .unwrap();
        deadline::scoped(Some(tokio::time::Instant::now()), router.oneshot(request))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_follower_preserves_the_leaders_protocol_and_error_body() {
        use crate::protocol::{VERSION_HEADER, decorate};

        const REFUSAL: &str = r#"{"ok":false,"code":"declined","message":"future peer"}"#;
        let leader = RouterForwarder::new(axum::Router::new().fallback(|| async {
            (
                StatusCode::UNPROCESSABLE_ENTITY,
                [(VERSION_HEADER, "2")],
                REFUSAL,
            )
        }));
        let follower = axum::Router::new()
            .fallback(move || async move {
                let response = leader
                    .forward(ForwardedRequest {
                        method: "POST".into(),
                        path: "/v1/mutate".into(),
                        headers: vec![],
                        body: "{}".into(),
                    })
                    .await
                    .unwrap();
                relay(response)
            })
            .layer(axum::middleware::from_fn(decorate));
        let request = Request::post("/v1/mutate").body(Body::from("{}")).unwrap();
        let response = follower.oneshot(request).await.unwrap();
        assert_eq!(response.headers()[VERSION_HEADER], "2");
        let bytes = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(bytes, REFUSAL);
    }

    #[tokio::test]
    async fn forwarded_sync_stops_at_the_first_chunk_over_budget() {
        for size in [7, 8, 9, 10] {
            let chunks = futures_util::stream::iter((0..size).map(|i| {
                assert!(i < 9, "read beyond the first oversized chunk");
                Ok::<_, std::io::Error>(vec![42u8])
            }));
            let reply = collect_response(200, vec![], Body::from_stream(chunks), Some(8))
                .await
                .unwrap();
            if size <= 8 {
                assert_eq!(reply.status, 200);
                assert_eq!(reply.body, vec![42; size]);
            } else {
                assert_eq!(reply.status, 502);
                let error: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
                assert_eq!(error["code"], "sync_too_large");
            }
        }
    }

    #[tokio::test]
    async fn forwarded_sync_does_not_mask_a_stream_failure() {
        let chunks = futures_util::stream::iter([Err::<Vec<u8>, _>(std::io::Error::other(
            "snapshot failed",
        ))]);
        assert!(matches!(
            collect_response(200, vec![], Body::from_stream(chunks), Some(8)).await,
            Err(MemberError::Failed { code, .. }) if code == "render"
        ));
    }
}
