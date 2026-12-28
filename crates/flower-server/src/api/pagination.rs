//! Stateless SQL reads on the authoritative group. The node only holds an
//! encryption key. Unless operators supply a shared key, a restart or a
//! different serving member requires a new traversal. No cursor can outlive
//! its original deadline.
use super::{ApiError, AppState, CallWire, TimedJson, args_from_json};
use axum::{
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use flower_cluster::{
    admission::{Admission, Class, Lease, REQUEST_OVERHEAD, input_bytes},
    exec::now_ms,
    node::{Node, NodeError},
};
use flower_crypto::{
    aead,
    hash::{Hasher, sha256},
};
use flower_engine::{
    auth::Authorized,
    certificate::Validity,
    engine::{CallOptions, ReadView},
    json::render,
    pagination::{SqlPage, SqlPageError, SqlPagePosition, SqlPageRequest},
};
use flower_protocol::{
    Incarnation, WatchHistory,
    pagination::{MAX_CURSOR_BYTES, MAX_PAGE_BYTES, MAX_PAGE_NUMBER, PageFields, PageMode},
};
use flower_sdk::Value;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{Duration, Instant};
use zeroize::Zeroizing;

const LIFETIME_MS: u64 = 10 * 60 * 1000;
const TOKEN_VERSION: u32 = 1;

// Reserve the largest possible snapshot envelope. All groups use ASCII
// names and a non-root identity appends '#' and 16 hexadecimal uid digits.
// A delta is sent only when its complete frame is smaller than the snapshot.
const SNAPSHOT_OVERHEAD: usize = b"event: snapshot\ndata: {\"revision\":,\"id\":,\"history\":{\"group\":\"\",\"incarnation\":\"\"},\"value\":}\n\n".len()
    + 3 * 20 + flower_cluster::group::MAX_NAME + 17;
pub(crate) const MAX_WINDOW_BYTES: usize = MAX_PAGE_BYTES - SNAPSHOT_OVERHEAD;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub(crate) struct Window {
    pub number: u64,
    pub size: u32,
}

impl Window {
    pub(super) fn from_fields(fields: &PageFields) -> Result<Self, ApiError> {
        fields
            .validate()
            .map_err(|s| ApiError::BadRequest(s.into()))?;
        if fields.mode != PageMode::Numbered {
            return Err(ApiError::BadRequest(
                "page watches require numbered mode".into(),
            ));
        }
        Ok(Self {
            number: fields.page.expect("validated page"),
            size: fields.page_size,
        })
    }
}

/// Dedicated token encryption key. Shared keys allow replay at another member.
pub(crate) struct CursorKey(Zeroizing<[u8; 32]>);

impl Default for CursorKey {
    fn default() -> Self {
        Self(Zeroizing::new(flower_crypto::aead::ephemeral_key()))
    }
}

#[derive(Serialize, Deserialize)]
struct Cursor {
    issued: u64,
    scope: [u8; 32],
    request: [u8; 32],
    incarnation: u64,
    binding: [u8; 32],
    revision: u64,
    after: Vec<u8>,
    remaining: Option<u64>,
}

fn error(code: &'static str, message: &'static str) -> NodeError {
    NodeError::Failure {
        code: code.into(),
        message: message.into(),
    }
}

fn restart() -> NodeError {
    error("cursor_restart", "start a new traversal")
}

fn budget() -> NodeError {
    error("page_budget", "the query exceeded the page resource budget")
}

fn unsupported() -> NodeError {
    error(
        "page_unsupported",
        "this query cannot prove the requested pagination guarantee",
    )
}

impl CursorKey {
    pub(super) fn from_secret(secret: [u8; 32]) -> Self {
        Self(Zeroizing::new(fingerprint(&[
            b"flower-sql-pagination-aead-v1",
            &secret,
        ])))
    }

    fn seal(&self, cursor: &Cursor) -> Result<String, NodeError> {
        // The serialized token is checked before encryption and base64 expansion.
        if cursor.after.len() > MAX_CURSOR_BYTES {
            return Err(budget());
        }
        let plain = serde_json::to_vec(cursor).map_err(|_| budget())?;
        let encoded_size = (plain.len() + aead::HEADER_LEN + aead::TAG_LEN) * 4;
        if encoded_size.div_ceil(3) > MAX_CURSOR_BYTES {
            return Err(budget());
        }
        let sealed = aead::seal(&self.0, TOKEN_VERSION, &aead::random_nonce(), &plain)
            .map_err(|_| budget())?;
        Ok(URL_SAFE_NO_PAD.encode(sealed))
    }

    fn open(&self, token: &str) -> Result<Cursor, NodeError> {
        if token.len() > MAX_CURSOR_BYTES {
            return Err(restart());
        }
        let sealed = URL_SAFE_NO_PAD.decode(token).map_err(|_| restart())?;
        let (version, plain) = aead::open(&self.0, &sealed).map_err(|_| restart())?;
        if version != TOKEN_VERSION {
            return Err(restart());
        }
        serde_json::from_slice(&plain).map_err(|_| restart())
    }
}

impl Cursor {
    fn validate(
        &self,
        scope: &[u8; 32],
        request: &[u8; 32],
        incarnation: u64,
        now: u64,
    ) -> Result<(), NodeError> {
        if self.scope != *scope {
            return Err(error("cursor_scope", "access to this traversal was lost"));
        }
        if self.request != *request || self.incarnation != incarnation {
            return Err(restart());
        }
        if now < self.issued || now - self.issued >= LIFETIME_MS {
            return Err(error("cursor_expired", "the traversal expired"));
        }
        Ok(())
    }
}

fn fingerprint(parts: &[&[u8]]) -> [u8; 32] {
    let mut hash = Hasher::default();
    for part in parts {
        hash.update(&(part.len() as u64).to_be_bytes());
        hash.update(part);
    }
    hash.finish()
}

pub(crate) fn bounded_options(options: &CallOptions) -> CallOptions {
    let cap = Instant::now() + Duration::from_secs(2);
    CallOptions {
        timestamp_ms: Some(now_ms()),
        deadline: Some(options.deadline.map_or(cap, |d| d.min(cap))),
        ..options.clone()
    }
}

fn page_failure(failure: flower_sdk::Failure) -> NodeError {
    match failure.code.as_str() {
        "SQL_PAGE_UNSUPPORTED" => unsupported(),
        "cursor_restart" => restart(),
        flower_sdk::error::codes::SQL_BUDGET | "page_budget" => budget(),
        _ => NodeError::failure(failure),
    }
}

fn read_failure(error: SqlPageError, resuming: bool) -> NodeError {
    match error {
        SqlPageError::Host(failure) if resuming && failure.code == "SQL_PAGE_UNSUPPORTED" => {
            restart()
        }
        SqlPageError::Host(failure) => page_failure(failure),
        SqlPageError::Application(failure) => NodeError::application(failure),
    }
}

// Keep the canonical row bytes in one bounded buffer. Passing the rows back
// through RawValue can reject a legitimate object whose first field happens
// to be serde_json’s private marker. Only fixed envelope fields go through
// Serde, including full-width history and revision counters.
fn render_page(fields: &impl Serialize, rows: Vec<Value>) -> Result<Vec<u8>, NodeError> {
    let suffix = serde_json::to_string(fields).map_err(|_| budget())?;
    let suffix = suffix.strip_prefix('{').ok_or_else(unsupported)?;
    let mut json = String::from(r#"{"rows":"#);
    let room = MAX_PAGE_BYTES.saturating_sub(suffix.len() + 1);
    Value::Array(rows)
        .write_canonical_json(&mut |part| {
            if part.len() > room.saturating_sub(json.len()) {
                return Err(flower_sdk::fail(
                    "page_budget",
                    "projected rows exceed the page budget",
                ));
            }
            json.push_str(part);
            Ok(())
        })
        .map_err(page_failure)?;
    json.push(',');
    json.push_str(suffix);
    Ok(json.into_bytes())
}

#[derive(Serialize)]
struct Numbered {
    total: u64,
    page_count: u64,
    page: u64,
    page_size: u32,
    has_previous: bool,
    has_next: bool,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Model {
    Numbered(Numbered),
    Sequence { done: bool, cursor: Option<String> },
}

#[derive(Serialize)]
struct Reply {
    #[serde(flatten)]
    model: Model,
    history: WatchHistory,
    revision: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    diagnostics: Option<serde_json::Value>,
}

/// Keep the visible model independent of its envelope's revision so foreign
/// commits cannot produce notifications solely by moving the clock.
fn numbered(page: &SqlPage, window: Window) -> Result<(Numbered, bool), NodeError> {
    let total = page
        .total
        .filter(|&t| t <= MAX_PAGE_NUMBER)
        .ok_or_else(unsupported)?;
    let number = page.effective_page.ok_or_else(unsupported)?;
    let page_count = total.div_ceil(window.size.into());
    Ok((
        Numbered {
            total,
            page_count,
            page: number,
            page_size: window.size,
            has_previous: number > 1,
            has_next: number < page_count,
        },
        number != window.number,
    ))
}

pub(crate) fn window_bytes(
    view: &ReadView,
    db: &[u8],
    authorized: &Authorized,
    args: &Value,
    options: &CallOptions,
    window: Window,
) -> Result<crate::watch::Rendered, NodeError> {
    let (page, cert) = view
        .sql_page_checked(
            db,
            authorized,
            args,
            options,
            SqlPageRequest {
                expected_binding: None,
                size: window.size,
                position: SqlPagePosition::Numbered(window.number),
            },
        )
        .map_err(|error| read_failure(error, false))?;
    let binding = Some(page.binding);
    let (model, clamped) = numbered(&page, window)?;
    let bytes = render_page(&model, page.rows)?;
    if bytes.len() > MAX_WINDOW_BYTES {
        return Err(budget());
    }
    Ok(crate::watch::Rendered {
        value: bytes,
        certificate: cert,
        clamped,
        binding,
    })
}

/// Keep the application's allocation charged through slices and clones handed to
/// the HTTP transport. Readers and their evaluation slots finish independently.
struct PageOutput {
    bytes: Vec<u8>,
    _lease: Lease,
}

impl AsRef<[u8]> for PageOutput {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

pub(crate) fn page_output(
    admission: &Admission,
    status: StatusCode,
    bytes: Vec<u8>,
) -> Result<Bytes, NodeError> {
    // Preserve a decided access refusal even when its full diagnostics do not
    // fit. Outstanding clients share these two fixed responses.
    let denied = || {
        let index = match status {
            StatusCode::UNAUTHORIZED => 0,
            StatusCode::FORBIDDEN => 1,
            _ => return None,
        };
        static DENIED: std::sync::LazyLock<[Bytes; 2]> = std::sync::LazyLock::new(|| {
            [401, 403].map(|status| {
                crate::watch::error::body(status, "unauthorized", "access denied", None, 1024)
                    .into()
            })
        });
        Some(DENIED[index].clone())
    };
    if bytes.len() > MAX_PAGE_BYTES {
        return denied().ok_or_else(budget);
    }
    let lease = match admission.lease(Class::Query, REQUEST_OVERHEAD + bytes.capacity()) {
        Ok(lease) => lease,
        Err(error) => return denied().ok_or_else(|| error.into()),
    };
    Ok(Bytes::from_owner(PageOutput {
        bytes,
        _lease: lease,
    }))
}

struct ReadPage {
    db: Vec<u8>,
    module: String,
    name: String,
    args: Value,
    options: CallOptions,
    fields: PageFields,
    explain: bool,
    group: String,
    key: Arc<CursorKey>,
}

impl ReadPage {
    async fn execute(self, node: &Arc<Node>) -> Result<Bytes, NodeError> {
        let bytes = input_bytes(&self.args) + self.fields.cursor.as_ref().map_or(0, String::len);
        let permit = node
            .admission()
            .acquire(Class::Query, &self.db, bytes)
            .await?;
        node.read_barrier().await?;
        let serving = node.clone();
        node.with_reader(move |reader| {
            let _permit = permit;
            let view = reader.view().map_err(NodeError::failure)?;
            page_output(serving.admission(), StatusCode::OK, self.on_view(&view)?)
        })
        .await
    }

    fn on_view(self, view: &ReadView) -> Result<Vec<u8>, NodeError> {
        view.serving(&self.db).map_err(NodeError::failure)?;
        let options = bounded_options(&self.options);
        let now = options.timestamp_ms.expect("server clock");
        let export = self.fields.mode == PageMode::Export;
        let authorize = if export {
            ReadView::authorize_export_certified
        } else {
            ReadView::authorize_page_certified
        };
        let (authorized, access) = authorize(
            view,
            &self.db,
            &self.module,
            &self.name,
            &self.args,
            &options,
        )
        .map_err(|failure| {
            if self.fields.cursor.is_some()
                && failure.code == flower_sdk::error::codes::UNKNOWN_METHOD
            {
                return error("cursor_scope", "access to this traversal was lost");
            }
            NodeError::failure(failure)
        })?;
        let revision = view.revision(&self.db).map_err(NodeError::failure)?;
        let incarnation = view.incarnation(&self.db).map_err(NodeError::failure)?;
        if incarnation == 0 {
            return Err(error(
                "page_history_unavailable",
                "database history is initializing",
            ));
        }
        let scope = sha256(&crate::watch::principal_bytes(authorized.principal())?);
        let request = fingerprint(&[
            self.group.as_bytes(),
            &self.db,
            self.module.as_bytes(),
            self.name.as_bytes(),
            &render(&self.args).map_err(|_| unsupported())?,
            &[self.fields.mode as u8],
            &self.fields.page_size.to_be_bytes(),
        ]);
        let prior = self
            .fields
            .cursor
            .as_ref()
            .map(|s| self.key.open(s))
            .transpose()?;
        if let Some(c) = &prior {
            c.validate(&scope, &request, incarnation, now)?;
            if export && c.revision != revision {
                return Err(restart());
            }
        }
        let position = match self.fields.page {
            Some(number) => SqlPagePosition::Numbered(number),
            None => SqlPagePosition::After {
                key: prior.as_ref().map(|c| c.after.clone()),
                remaining: prior.as_ref().and_then(|c| c.remaining),
            },
        };
        let read = if export {
            ReadView::sql_export_page
        } else {
            ReadView::sql_page_checked
        };
        let result = read(
            view,
            &self.db,
            &authorized,
            &self.args,
            &options,
            SqlPageRequest {
                expected_binding: prior.as_ref().map(|c| c.binding),
                size: self.fields.page_size,
                position,
            },
        );
        // A grant established through a managed key can change during the SQL
        // call, including a call which returns application error details.
        view.check_page_keys(access.reads_keys())
            .map_err(NodeError::failure)?;
        let (page, cert) = result.map_err(|error| read_failure(error, prior.is_some()))?;
        let diagnostics = self.explain.then(|| {
            serde_json::json!({
                "plan":"ranked_index", "candidates_examined":page.examined,
                "exact_numbered":page.exact_numbered, "nodes_read":page.nodes_read,
                "node_bytes_read": page.node_bytes_read,
            })
        });
        let binding = page.binding;
        if prior.as_ref().is_some_and(|c| c.binding != binding) {
            return Err(restart());
        }
        if export
            && (cert.is_broad()
                || access.is_broad()
                || cert.reads_keys()
                || cert.validity() != Validity::Stable
                || access.reads_keys()
                || access.validity() == Validity::Polled)
        {
            return Err(unsupported());
        }
        let model = match self.fields.page {
            Some(number) => Model::Numbered(
                numbered(
                    &page,
                    Window {
                        size: self.fields.page_size,
                        number,
                    },
                )?
                .0,
            ),
            None => {
                let cursor = page
                    .next_key
                    .map(|after| {
                        self.key.seal(&Cursor {
                            issued: prior.as_ref().map_or(now, |c| c.issued),
                            scope,
                            request,
                            incarnation,
                            revision,
                            binding,
                            after,
                            remaining: page.remaining,
                        })
                    })
                    .transpose()?;
                Model::Sequence {
                    done: cursor.is_none(),
                    cursor,
                }
            }
        };
        let reply = Reply {
            model,
            diagnostics,
            revision,
            history: WatchHistory {
                group: self.group,
                incarnation: Incarnation(incarnation),
            },
        };
        render_page(&reply, page.rows)
    }
}

/// Keep the routing markers and retry hints of transport refusals. Bound and
/// charge application diagnostics before releasing any error to a slow client.
pub(super) fn page_error(node: &Node, error: NodeError) -> Result<Response, ApiError> {
    match &error {
        NodeError::Forward { .. } | NodeError::Overloaded { .. } => Err(ApiError::node(error)),
        NodeError::Failure { code, .. } if crate::groups::placement_status(code).is_some() => {
            Err(ApiError::node(error))
        }
        _ => super::watch_problem(&error, MAX_PAGE_BYTES, Some(node)),
    }
}

/// Page replies identify the read by database revision, with no causal log
/// position to acknowledge. Refuse an explicit floor instead of ignoring it.
pub(super) fn check_read_headers(headers: &HeaderMap) -> Result<(), ApiError> {
    if headers.contains_key(flower_protocol::AT_LEAST_HEADER) {
        return Err(ApiError::BadRequest(
            "SQL pages do not carry a causal log position".into(),
        ));
    }
    Ok(())
}

pub(super) async fn post_page(
    State(state): State<AppState>,
    headers: HeaderMap,
    TimedJson(body): TimedJson<flower_protocol::request::PageRequest>,
) -> Result<Response, ApiError> {
    check_read_headers(&headers)?;
    body.fields
        .validate()
        .map_err(|s| ApiError::BadRequest(s.into()))?;
    let flower_protocol::request::PageRequest {
        call: body, fields, ..
    } = body;
    let options = body.call_options(&state.trust(&headers))?;
    let args = args_from_json(&body.args)?.unwrap_or(Value::Null);
    let read = ReadPage {
        db: body.db.into_bytes(),
        module: body.module,
        name: body.name,
        args,
        options,
        fields,
        explain: headers
            .get("x-flower-page-explain")
            .is_some_and(|h| h == "1")
            && state.authorized(&headers, super::Role::Admin),
        group: state.node.group().to_string(),
        key: state.cursor_key,
    };
    let bytes = match read.execute(&state.node).await {
        Ok(bytes) => bytes,
        Err(error) => return page_error(&state.node, error),
    };
    Ok((
        [
            (axum::http::header::CONTENT_TYPE, "application/json"),
            (axum::http::header::CACHE_CONTROL, "no-store"),
        ],
        bytes,
    )
        .into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(issued: u64) -> Cursor {
        Cursor {
            issued,
            scope: [3; 32],
            request: [7; 32],
            incarnation: 18,
            binding: [9; 32],
            revision: 15,
            after: b"courier-secret-id".to_vec(),
            remaining: Some(999),
        }
    }

    fn code<T>(result: Result<T, NodeError>) -> String {
        match result {
            Err(NodeError::Failure { code, .. }) => code,
            _ => panic!("expected a host refusal"),
        }
    }

    #[test]
    fn denied_outputs_preserve_401_and_403_when_admission_bytes_are_exhausted() {
        let admission = Admission::new(flower_cluster::admission::AdmissionConfig::default());
        let limit = admission.metrics().input_budget_bytes;
        let _held = admission.lease(Class::Query, limit).unwrap();
        assert!(matches!(
            page_output(&admission, StatusCode::OK, vec![1]),
            Err(NodeError::Overloaded { .. })
        ));
        for status in [StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN] {
            let first = page_output(&admission, status, vec![1]).unwrap();
            let second = page_output(&admission, status, vec![2; MAX_PAGE_BYTES + 1]).unwrap();
            assert_eq!(first.as_ptr(), second.as_ptr());
            let body: serde_json::Value = serde_json::from_slice(&first).unwrap();
            assert_eq!(body["problem"]["status"], status.as_u16());
            assert_eq!(body["problem"]["origin"], "authorization");
        }
        assert_eq!(admission.metrics().ingress_bytes, limit);
    }

    #[test]
    fn oversized_rows_refuse_the_page_and_wire_rows_retain_negative_zero() {
        let huge = Value::String("x".repeat(MAX_PAGE_BYTES));
        let reply = Reply {
            model: Model::Sequence {
                done: true,
                cursor: None,
            },
            history: WatchHistory {
                group: "root".into(),
                incarnation: Incarnation(4),
            },
            revision: 53,
            diagnostics: None,
        };
        assert_eq!(code(render_page(&reply, vec![huge])), "page_budget");
        let fields =
            flower_protocol::json::parse_value(br#"{"$serde_json::private::RawValue":"null"}"#)
                .unwrap();
        let body = render_page(&reply, vec![Value::Number(-0.0), fields]).unwrap();
        let wire = flower_protocol::json::parse_json(&body).unwrap();
        assert!(wire["rows"][0].as_f64().unwrap().is_sign_negative());
        assert_eq!(wire["rows"][1]["$serde_json::private::RawValue"], "null");
        assert_eq!(wire["history"]["incarnation"], "4");
        assert_eq!(wire["done"], true);
        assert!(wire.get("diagnostics").is_none());
    }

    #[test]
    fn cursor_key_authenticates_all_fields_and_enforces_original_lifetime() {
        let key = CursorKey::default();
        let cursor = key.seal(&token(100)).unwrap();
        assert_ne!(cursor, key.seal(&token(100)).unwrap());
        let sealed = URL_SAFE_NO_PAD.decode(&cursor).unwrap();
        assert!(!sealed.windows(17).any(|s| s == b"courier-secret-id"));
        let opened = key.open(&cursor).unwrap();
        let expiry = 100 + LIFETIME_MS;
        assert_eq!(opened.remaining, Some(999));
        opened.validate(&[3; 32], &[7; 32], 18, expiry - 1).unwrap();
        for now in [99, expiry] {
            assert_eq!(
                code(opened.validate(&[3; 32], &[7; 32], 18, now)),
                "cursor_expired"
            );
        }
        for now in [100, expiry] {
            assert_eq!(
                code(opened.validate(&[4; 32], &[7; 32], 18, now)),
                "cursor_scope"
            );
            assert_eq!(
                code(opened.validate(&[3; 32], &[8; 32], 18, now)),
                "cursor_restart"
            );
            assert_eq!(
                code(opened.validate(&[3; 32], &[7; 32], 19, now)),
                "cursor_restart"
            );
        }
        assert_eq!(code(CursorKey::default().open(&cursor)), "cursor_restart");
        for i in [0, aead::HEADER_LEN - 1, aead::HEADER_LEN, sealed.len() - 1] {
            let mut corrupted = sealed.clone();
            corrupted[i] ^= 0x80;
            assert_eq!(
                code(key.open(&URL_SAFE_NO_PAD.encode(corrupted))),
                "cursor_restart"
            );
        }
        let mut too_large = token(100);
        too_large.after = vec![255; MAX_CURSOR_BYTES];
        assert_eq!(code(key.seal(&too_large)), "page_budget");
        assert_eq!(
            code(key.open(&"A".repeat(MAX_CURSOR_BYTES + 1))),
            "cursor_restart"
        );
    }
}
