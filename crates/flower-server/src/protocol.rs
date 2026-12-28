//! Protocol negotiation and uniform error extensions, including queue refusals.
use axum::{
    body::{Body, HttpBody, to_bytes},
    extract::Request,
    middleware::Next,
    response::Response,
};

pub(crate) const VERSION_HEADER: &str = "x-flower-protocol-version";

pub async fn decorate(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    // A forwarded reply was already decorated by the serving member.
    // Preserve its version and avoid reinterpreting its error envelope.
    if response.headers().contains_key(VERSION_HEADER) {
        return response;
    }
    response
        .headers_mut()
        .insert(VERSION_HEADER, axum::http::HeaderValue::from_static("1"));
    let status = response.status().as_u16();
    // Queue, timer and retry-session refusals carry their problem in
    // Outcome. Never buffer successful responses to look for one.
    if status < 400
        || response
            .extensions()
            .get::<crate::watch::error::EncodedProblem>()
            .is_some()
    {
        return response;
    }
    let (mut parts, body) = response.into_parts();
    // A materialized JSON refusal can include a guest's full details.
    // Keep the inspection limit for streams of unknown length.
    let limit = body
        .size_hint()
        .exact()
        .and_then(|size| usize::try_from(size).ok())
        .unwrap_or(crate::api::DEFAULT_CALL_LIMIT);
    let bytes = match to_bytes(body, limit).await {
        Ok(bytes) => bytes,
        Err(error) => {
            parts.status = axum::http::StatusCode::INTERNAL_SERVER_ERROR;
            parts.headers.remove(axum::http::header::CONTENT_LENGTH);
            parts.headers.insert(
                axum::http::header::CONTENT_TYPE,
                axum::http::HeaderValue::from_static("application/json"),
            );
            let body = serde_json::json!({"ok":false,"code":"invalid_error_response","message":error.to_string()});
            return Response::from_parts(parts, Body::from(body.to_string()));
        }
    };
    let Ok(mut json) = flower_protocol::json::parse_wire_json(&bytes) else {
        return Response::from_parts(parts, Body::from(bytes));
    };
    if json.get("ok").and_then(serde_json::Value::as_bool) != Some(false) {
        return Response::from_parts(parts, Body::from(bytes));
    }
    let problem = flower_protocol::Problem::from_body(status, &bytes, None);
    json["problem"] = serde_json::to_value(problem).expect("problem serializes");
    parts.headers.remove(axum::http::header::CONTENT_LENGTH);
    Response::from_parts(parts, Body::from(json.to_string()))
}
