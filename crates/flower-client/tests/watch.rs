//! Watch deltas on the client: patches from a live server apply to the
//! value a watch holds, and a patch the watch cannot apply resyncs it
//! from a fresh snapshot, without deltas after repeated gaps.

mod fixtures;

use fixtures::{hc, s};

use futures_util::{StreamExt, future::BoxFuture};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flower_client::client::{FlowerClient, MutationOptions, RequestOptions};
use flower_client::error::FlowerError;
use flower_client::transport::{
    Credentials, HttpTransport, StreamResponse, Transport, TransportResponse,
};
use flower_client::watch::{MAX_GAPS, SubscribeOptions, Update, WatchEvent, WatchOptions};
use flower_cluster::network::{InProcessFactory, Registry};
use flower_cluster::node::Node;
use flower_cluster::statemachine::RuntimeFactory;
use flower_engine::runtime::{CallKind, ClosureRuntime, HostCall};
use flower_sdk::abi::HostOp;
use flower_sdk::{Failure, Value, fail};
use flower_server::api::{AppState, serve};

fn field(value: &Value, name: &str) -> Value {
    match value {
        Value::Object(map) => map.get(name).cloned().unwrap_or(Value::Null),
        _ => Value::Null,
    }
}

/// `put` stores a title under a key; `list` returns every title, and
/// fails with details while one is `refused`.
struct Factory;

impl RuntimeFactory for Factory {
    fn build(
        &self,
        _db: &[u8],
        _module: &str,
        _wasm: &[u8],
        _manifest: &Value,
    ) -> Result<Box<dyn flower_engine::runtime::Runtime>, String> {
        Ok(Box::new(ClosureRuntime::new(
            |kind: CallKind, _module: &str, name: &str, args: &Value, host: &mut dyn HostCall| {
                match (kind, name) {
                    (CallKind::Mutation, "put") => {
                        let Value::String(key) = field(args, "key") else {
                            return Err(fail("TYPE_MISMATCH", "needs a key"));
                        };
                        let mut row = std::collections::BTreeMap::new();
                        row.insert("title".to_string(), field(args, "title"));
                        hc(
                            host,
                            HostOp::Set,
                            vec![
                                s(""),
                                s("tasks"),
                                s(&format!("\"{key}\"")),
                                Value::Object(row),
                            ],
                        )?;
                        Ok(s("ok"))
                    }
                    (CallKind::Query, "list") => {
                        let page = hc(
                            host,
                            HostOp::Scan,
                            vec![s(""), s("tasks"), Value::Number(100.0), Value::Null],
                        )?;
                        let Value::Array(rows) = field(&page, "rows") else {
                            return Err(fail("TYPE_MISMATCH", "page rows"));
                        };
                        let titles: Vec<Value> = rows
                            .into_iter()
                            .map(|row| match row {
                                Value::Array(pair) if pair.len() == 2 => field(&pair[1], "title"),
                                _ => Value::Null,
                            })
                            .collect();
                        if titles.contains(&s("refused")) {
                            let details = (0..flower_sdk::value::MAX_VALUE_DEPTH)
                                .fold(Value::Number(-0.0), |value, _| Value::Array(vec![value]));
                            return Err(Failure::with_details(
                                "LIST_REFUSED",
                                "a task is refused",
                                details,
                            ));
                        }
                        Ok(Value::Array(titles))
                    }
                    _ => Err(fail("UNKNOWN_METHOD", "unknown definition")),
                }
            },
        )))
    }
}

async fn serve_node(dir: &std::path::Path) -> String {
    let registry = Registry::new();
    let node = Node::open(
        1,
        &dir.join("n1"),
        Arc::new(openraft::Config::default()),
        InProcessFactory::new(registry.clone()),
        Arc::new(Factory),
    )
    .await
    .unwrap();
    registry.register(1, node.raft().clone());
    node.initialize(BTreeSet::from([1])).await.unwrap();
    for _ in 0..500 {
        if node.status().leader == Some(1) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let state = AppState::new(Arc::new(node)).with_admin_token("secret".to_string());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(serve(listener, state));
    let admin = FlowerClient::builder(&base)
        .credentials(Credentials::Token("secret".to_string()))
        .build()
        .unwrap();
    let manifest = serde_json::json!({
        "collections": [{
            "name": "tasks",
            "key": {"type": "string"},
            "value": {"type": "object", "fields": [
                {"name": "title", "schema": {"type": "string"}, "optional": false}
            ]},
            "indexes": [],
            "references": []
        }],
        "definitions": [
            {"name": "put", "kind": "mutation", "args": {"type": "json"}},
            {"name": "list", "kind": "query", "args": {"type": "json"}}
        ],
        "triggers": [],
        "http": [
            {"alias": "put", "definition": "put"},
            {"alias": "list", "definition": "list"}
        ]
    });
    admin
        .deploy(
            "db",
            "app",
            None,
            b"{}",
            &manifest,
            &RequestOptions::default(),
        )
        .await
        .unwrap();
    base
}

/// Capture the bytes of the actual native HTTP watch without changing them.
struct RecordingHttp {
    http: HttpTransport,
    received: Arc<Mutex<Vec<u8>>>,
}

#[async_trait::async_trait]
impl Transport for RecordingHttp {
    async fn post(
        &self,
        path: &str,
        body: &[u8],
        credentials: Option<&Credentials>,
    ) -> Result<TransportResponse, FlowerError> {
        self.http.post(path, body, credentials).await
    }

    async fn get(
        &self,
        path: &str,
        credentials: Option<&Credentials>,
    ) -> Result<TransportResponse, FlowerError> {
        self.http.get(path, credentials).await
    }

    async fn post_stream(
        &self,
        path: &str,
        body: &[u8],
        credentials: Option<&Credentials>,
    ) -> Result<StreamResponse, FlowerError> {
        let request: serde_json::Value = serde_json::from_slice(body).unwrap();
        assert_eq!(path, "/v1/watch");
        assert_eq!(request["deltas"], true);
        let mut response = self.http.post_stream(path, body, credentials).await?;
        let received = self.received.clone();
        response.body = Box::pin(response.body.inspect(move |chunk| {
            if let Ok(bytes) = chunk {
                received.lock().unwrap().extend_from_slice(bytes);
            }
        }));
        Ok(response)
    }
}

#[tokio::test]
async fn watches_apply_the_patches_a_live_server_sends() {
    let dir = tempfile::tempdir().unwrap();
    let base = serve_node(dir.path()).await;
    let client = FlowerClient::builder(&base).build().unwrap();
    let long = "a title long enough that a patch beats the whole list";
    let put = |key: &'static str| {
        let client = client.clone();
        async move {
            client
                .mutate::<_, serde_json::Value>(
                    "db",
                    "app",
                    "put",
                    &serde_json::json!({"key": key, "title": long}),
                    &MutationOptions::default(),
                )
                .await
                .unwrap();
        }
    };
    put("a").await;
    let received = Arc::new(Mutex::new(Vec::new()));
    let watcher = FlowerClient::builder(&base)
        .transport(Arc::new(RecordingHttp {
            http: HttpTransport::new(&base, Duration::from_secs(5)).unwrap(),
            received: received.clone(),
        }))
        .build()
        .unwrap();
    let mut subscription = watcher.subscribe::<Vec<String>>(
        "db",
        "app",
        "list",
        &serde_json::Value::Null,
        &SubscribeOptions::default(),
    );
    let first: Update<Vec<String>> =
        tokio::time::timeout(Duration::from_secs(10), subscription.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    assert_eq!(first.value, [long]);
    let mut expected = vec![long];
    for key in ["b", "c", "d"] {
        put(key).await;
        expected.push(long);
        let update = tokio::time::timeout(Duration::from_secs(10), subscription.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(update.value, expected);
        let oracle = client
            .query::<_, Vec<String>>(
                "db",
                "app",
                "list",
                &serde_json::Value::Null,
                &RequestOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(update.value, oracle.value);
        assert!(!update.reset, "a patch resynced");
    }
    let received = received.lock().unwrap();
    let wire = std::str::from_utf8(&received).unwrap();
    assert_eq!(wire.matches("event: snapshot\n").count(), 1, "{wire}");
    assert!(wire.contains("event: patch\n"), "{wire}");
}

#[tokio::test]
async fn a_watch_returns_full_depth_failure_details_before_and_after_open() {
    let dir = tempfile::tempdir().unwrap();
    let base = serve_node(dir.path()).await;
    let client = FlowerClient::builder(&base).build().unwrap();
    let put = |title: &'static str| {
        let client = client.clone();
        async move {
            client
                .mutate::<_, serde_json::Value>(
                    "db",
                    "app",
                    "put",
                    &serde_json::json!({"key": title, "title": title}),
                    &MutationOptions::default(),
                )
                .await
                .unwrap();
        }
    };
    put("fine").await;
    let mut subscription = client.subscribe::<serde_json::Value>(
        "db",
        "app",
        "list",
        &serde_json::Value::Null,
        &SubscribeOptions::default(),
    );
    let first = tokio::time::timeout(Duration::from_secs(10), subscription.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first.value, serde_json::json!(["fine"]));
    // The query now fails: the subscriber gets the failure the query
    // answers, details included.
    put("refused").await;
    let ended = tokio::time::timeout(Duration::from_secs(10), subscription.next())
        .await
        .unwrap()
        .unwrap();
    match ended {
        Err(FlowerError::Http(problem)) => {
            assert_eq!(problem.code, "LIST_REFUSED");
            assert_full_depth_details(problem.details);
            assert_eq!(problem.status, 422);
            assert_eq!(problem.origin, flower_client::Origin::Application);
            assert_eq!(problem.execution, flower_client::Execution::Decided);
            assert!(!problem.retryable);
        }
        other => panic!("expected the query's failure, got {other:?}"),
    }

    let opened = client
        .watch::<serde_json::Value>(
            "db",
            "app",
            "list",
            &serde_json::Value::Null,
            &WatchOptions::default(),
        )
        .await;
    match opened {
        Err(FlowerError::Business {
            code,
            message,
            details,
            ..
        }) => {
            assert_eq!(code, "LIST_REFUSED");
            assert_eq!(message, "a task is refused");
            assert_full_depth_details(details);
        }
        Ok(_) => panic!("a refused watch unexpectedly opened"),
        Err(other) => panic!("expected the query's failure before open, got {other:?}"),
    }
}

fn assert_full_depth_details(details: Option<serde_json::Value>) {
    let details = details.expect("the application details were omitted");
    let mut value = &details;
    for _ in 0..flower_sdk::value::MAX_VALUE_DEPTH {
        let items = value.as_array().expect("expected an array");
        assert_eq!(items.len(), 1);
        value = &items[0];
    }
    assert_eq!(value.as_f64().unwrap().to_bits(), (-0.0_f64).to_bits());
}

/// A transport serving scripted watch streams and recording the paths
/// they were opened with.
struct Scripted {
    paths: Mutex<Vec<String>>,
    stream: Box<dyn Fn(usize) -> BoxFuture<'static, StreamResponse> + Send + Sync>,
}

#[async_trait::async_trait]
impl Transport for Scripted {
    async fn post(
        &self,
        _path: &str,
        _body: &[u8],
        _credentials: Option<&Credentials>,
    ) -> Result<TransportResponse, FlowerError> {
        Err(FlowerError::Transport("no POST in this script".to_string()))
    }

    async fn get(
        &self,
        _path: &str,
        _credentials: Option<&Credentials>,
    ) -> Result<TransportResponse, FlowerError> {
        Err(FlowerError::Transport("no GET in this script".to_string()))
    }

    async fn post_stream(
        &self,
        path: &str,
        body: &[u8],
        _credentials: Option<&Credentials>,
    ) -> Result<StreamResponse, FlowerError> {
        let connect = {
            let mut paths = self.paths.lock().unwrap();
            paths.push(format!("{path} {}", String::from_utf8_lossy(body)));
            paths.len() - 1
        };
        Ok((self.stream)(connect).await)
    }
}

fn response(text: String) -> StreamResponse {
    StreamResponse {
        status: 200,
        retry_after_ms: None,
        body: Box::pin(
            futures_util::stream::once(async { Ok(text.into_bytes()) })
                .chain(futures_util::stream::pending()),
        ),
    }
}

fn scripted(
    stream: impl Fn(usize) -> String + Send + Sync + 'static,
) -> (Arc<Scripted>, FlowerClient) {
    scripted_response(move |connect| std::future::ready(response(stream(connect))))
}

fn scripted_response<F: Future<Output = StreamResponse> + Send + 'static>(
    stream: impl Fn(usize) -> F + Send + Sync + 'static,
) -> (Arc<Scripted>, FlowerClient) {
    let transport = Arc::new(Scripted {
        paths: Mutex::new(Vec::new()),
        stream: Box::new(move |i| Box::pin(stream(i))),
    });
    let client = FlowerClient::builder("http://scripted.invalid")
        .transport(transport.clone())
        .build()
        .unwrap();
    (transport, client)
}

fn snapshot(revision: u64, id: u64, value: &str) -> String {
    format!(
        "event: snapshot\ndata: {{\"revision\":{revision},\"id\":{id},\"history\":null,\"value\":{value}}}\n\n"
    )
}

fn patch(revision: u64, id: u64, base: u64, operations: &str) -> String {
    format!(
        "event: patch\ndata: {{\"revision\":{revision},\"id\":{id},\"base\":{base},\"patch\":{operations}}}\n\n"
    )
}

async fn next(watch: &mut flower_client::watch::DeltaStream) -> WatchEvent {
    tokio::time::timeout(Duration::from_secs(5), watch.next_event())
        .await
        .expect("no event")
        .expect("watch ended")
        .expect("watch failed")
}

#[tokio::test]
async fn a_patch_for_another_base_resyncs_from_a_fresh_snapshot() {
    let (transport, client) = scripted(|connect| match connect {
        // The second patch names a value this stream never held, though
        // it would apply to the one it holds.
        0 => [
            snapshot(1, 10, "[1]"),
            patch(2, 11, 10, r#"[{"op":"add","path":"/1","value":2}]"#),
            patch(4, 13, 12, r#"[{"op":"add","path":"/2","value":4}]"#),
        ]
        .concat(),
        _ => [
            snapshot(4, 20, "[1,2,3,4]"),
            patch(5, 21, 20, r#"[{"op":"add","path":"/-","value":5}]"#),
        ]
        .concat(),
    });
    let mut watch = client
        .watch_deltas(
            "db",
            "app",
            "list",
            &serde_json::Value::Null,
            &WatchOptions::default(),
        )
        .await
        .unwrap();
    let mut seen = Vec::new();
    for _ in 0..4 {
        seen.push(match next(&mut watch).await {
            WatchEvent::Snapshot { revision, value } => (revision, value, false),
            WatchEvent::Reset { revision, value } => (revision, value, true),
        });
    }
    assert_eq!(
        seen,
        vec![
            (1, serde_json::json!([1]), false),
            (2, serde_json::json!([1, 2]), false),
            (4, serde_json::json!([1, 2, 3, 4]), true),
            (5, serde_json::json!([1, 2, 3, 4, 5]), false),
        ]
    );
    let paths = transport.paths.lock().unwrap().clone();
    assert_eq!(paths.len(), 2);
    assert!(
        paths.iter().all(|path| path.contains(r#""deltas":true"#)),
        "{paths:?}"
    );
}

#[tokio::test]
async fn patches_that_do_not_apply_resync_subscriptions_as_resets() {
    let (transport, client) = scripted(|connect| match connect {
        // Removing what is not there cannot apply.
        0 => [
            snapshot(1, 10, r#"{"a":1}"#),
            patch(2, 11, 10, r#"[{"op":"remove","path":"/b"}]"#),
        ]
        .concat(),
        _ => snapshot(2, 30, r#"{"b":2}"#),
    });
    let mut subscription = client.subscribe::<serde_json::Value>(
        "db",
        "app",
        "list",
        &serde_json::Value::Null,
        &SubscribeOptions::default(),
    );
    let mut updates = Vec::new();
    for _ in 0..2 {
        let update = tokio::time::timeout(Duration::from_secs(5), subscription.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        updates.push((update.revision, update.value, update.reset));
    }
    assert_eq!(
        updates,
        vec![
            (1, serde_json::json!({"a": 1}), true),
            (2, serde_json::json!({"b": 2}), true),
        ]
    );
    assert_eq!(transport.paths.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn batched_snapshots_change_or_clear_connection_history() {
    let (_transport, client) = scripted(|_| {
        let start = snapshot(30, 1, "1").replace(
            r#""history":null,"value":"#,
            r#""history":{"group":"g","incarnation":"1"},"value":"#,
        );
        let reset = snapshot(1, 3, "3").replace(
            r#""history":null,"value":"#,
            r#""history":{"group":"g","incarnation":"2"},"value":"#,
        );
        [
            start,
            patch(30, 2, 1, r#"[{"op":"replace","path":"","value":2}]"#),
            reset,
            snapshot(0, 4, "4"),
        ]
        .concat()
    });
    let mut watch = client.subscribe::<u64>(
        "db",
        "app",
        "list",
        &serde_json::Value::Null,
        &SubscribeOptions::default(),
    );
    for (value, incarnation, reset) in [
        (1, Some(1), true),
        (2, Some(1), false),
        (3, Some(2), true),
        (4, None, true),
    ] {
        let update = tokio::time::timeout(Duration::from_secs(2), watch.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(update.value, value);
        assert_eq!(update.reset, reset);
        assert_eq!(update.history.map(|h| h.incarnation.0), incarnation);
        assert_eq!(update.read_token.map(|t| t.incarnation.0), incarnation);
    }
}

#[tokio::test]
async fn malformed_patch_operations_discard_buffered_values() {
    let (transport, client) = scripted(|connect| {
        let snapshot = snapshot(1, 1, "1");
        let patch = match connect {
            0 => r#"{"revision":1,"id":2,"base":1,"patch":[{"op":"replace","path":"/"}]}"#,
            1 => {
                r#"{"revision":1,"id":2,"base":1,"patch":[{"op":"replace","path":"","path":"/","value":2}]}"#
            }
            _ => return snapshot,
        };
        format!(
            "{snapshot}event: patch\ndata: {patch}\n\nevent: snapshot\ndata: {{\"revision\":2,\"id\":2,\"history\":null,\"value\":999}}\n\n"
        )
    });
    let mut watch = client
        .watch_deltas(
            "db",
            "app",
            "list",
            &serde_json::Value::Null,
            &WatchOptions::default(),
        )
        .await
        .unwrap();
    for index in 0..3 {
        let frame = next(&mut watch).await;
        assert_eq!(matches!(frame, WatchEvent::Reset { .. }), index > 0);
        match frame {
            WatchEvent::Reset { value, .. } | WatchEvent::Snapshot { value, .. } => {
                assert_eq!(value, 1)
            }
        }
    }
    assert_eq!(transport.paths.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn repeated_gaps_stop_asking_for_deltas() {
    // Every connection sends a patch that never applies.
    let (transport, client) = scripted(|connect| {
        [
            snapshot(1, connect as u64 * 10, "[]"),
            patch(2, 999, 998, "[]"),
        ]
        .concat()
    });
    let mut watch = client
        .watch_deltas(
            "db",
            "app",
            "list",
            &serde_json::Value::Null,
            &WatchOptions::default(),
        )
        .await
        .unwrap();
    for _ in 0..=MAX_GAPS {
        next(&mut watch).await;
    }
    // A server ignoring the downgrade cannot keep reopening the connection.
    assert!(matches!(
        watch.next_event().await,
        Some(Err(flower_client::FlowerError::Decode(_)))
    ));
    assert!(watch.next_event().await.is_none());
    let paths = transport.paths.lock().unwrap().clone();
    assert_eq!(paths.len(), MAX_GAPS as usize + 1);
    for (connect, path) in paths.iter().enumerate() {
        assert!(path.contains(r#""watch_envelope":2"#));
        assert_eq!(
            path.contains(r#""deltas":true"#),
            connect < MAX_GAPS as usize,
            "connection {connect}: {path}"
        );
    }
}

#[tokio::test]
async fn a_cancelled_poll_resumes_resync_without_the_abandoned_body() {
    let lane = Arc::new(());
    let signal = Arc::new(tokio::sync::Notify::new());
    let (transport, client) = scripted_response({
        let lane = Arc::downgrade(&lane);
        let signal = signal.clone();
        move |connect| {
            let lane = lane.upgrade().unwrap();
            let signal = signal.clone();
            async move {
                match connect {
                    0 => {
                        let mut reply = response(
                            [
                                snapshot(1, 1, "1"),
                                patch(2, 2, 0, "[]"),
                                snapshot(3, 3, "999"),
                            ]
                            .concat(),
                        );
                        reply.body = Box::pin(reply.body.map(move |chunk| {
                            let _guard = &lane;
                            chunk
                        }));
                        reply
                    }
                    1 => {
                        signal.notify_one();
                        std::future::pending().await
                    }
                    _ => {
                        assert_eq!(
                            Arc::strong_count(&lane),
                            2,
                            "abandoned response still owns its lane"
                        );
                        response(snapshot(4, 4, "4"))
                    }
                }
            }
        }
    });
    let mut watch = client
        .watch_deltas(
            "db",
            "app",
            "list",
            &serde_json::Value::Null,
            &WatchOptions::default(),
        )
        .await
        .unwrap();
    assert!(matches!(
        next(&mut watch).await,
        WatchEvent::Snapshot { revision: 1, .. }
    ));
    tokio::select! {
        _ = signal.notified() => {}
        _ = watch.next_event() => panic!("the recovery request must still be waiting for headers"),
    }
    assert!(matches!(
        next(&mut watch).await,
        WatchEvent::Reset { revision: 4, .. }
    ));
    assert_eq!(transport.paths.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn a_snapshot_downgrade_survives_a_later_clean_eof() {
    let (transport, client) = scripted_response(|connect| async move {
        if connect == MAX_GAPS as usize {
            let mut reply = response(String::new());
            reply.body = Box::pin(futures_util::stream::iter([Ok(
                snapshot(1, 1, "1").into_bytes()
            )]));
            reply
        } else if connect < MAX_GAPS as usize {
            response([snapshot(1, 1, "1"), patch(2, 3, 2, "[]")].concat())
        } else {
            response(snapshot(2, 2, "2"))
        }
    });
    let mut watch = client.subscribe::<u64>(
        "db",
        "app",
        "list",
        &serde_json::Value::Null,
        &SubscribeOptions::default(),
    );
    for _ in 0..MAX_GAPS + 2 {
        watch.next().await.unwrap().unwrap();
    }
    let paths = transport.paths.lock().unwrap();
    assert_eq!(paths.len(), MAX_GAPS as usize + 2);
    for (index, path) in paths.iter().enumerate() {
        assert_eq!(
            path.contains(r#""deltas":true"#),
            index < MAX_GAPS as usize,
            "connection {index}"
        );
    }
}

#[tokio::test]
async fn a_refusal_with_a_stalled_body_obeys_connect_timeout_and_status() {
    let (transport, client) = scripted_response(|_| async {
        let mut reply = response(String::new());
        reply.status = 403;
        reply
    });
    let options = WatchOptions {
        timeout: Some(Duration::from_millis(10)),
        ..Default::default()
    };
    let error = tokio::time::timeout(
        Duration::from_secs(1),
        client.watch_deltas("db", "app", "list", &serde_json::Value::Null, &options),
    )
    .await
    .expect("connect timeout includes the refusal body")
    .unwrap_err();
    assert_eq!(error.problem().unwrap().status, 403);
    assert_eq!(transport.paths.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn monotonic_filter_preserves_the_reset_for_the_first_delivered_update() {
    fn same_history(revision: u64, id: u64) -> String {
        snapshot(revision, id, "5").replace(
            r#""history":null,"value":"#,
            r#""history":{"group":"g","incarnation":"1"},"value":"#,
        )
    }
    let (_, client) = scripted_response(|connect| async move {
        if connect == 0 {
            let mut first = response(String::new());
            first.body = Box::pin(futures_util::stream::iter([Ok(
                same_history(5, 1).into_bytes()
            )]));
            first
        } else {
            response([same_history(4, 2), patch(5, 3, 2, "[]")].concat())
        }
    });
    let options = SubscribeOptions {
        monotonic: true,
        ..Default::default()
    };
    let mut watch =
        client.subscribe::<u64>("db", "app", "list", &serde_json::Value::Null, &options);
    for _ in 0..2 {
        let update = watch.next().await.unwrap().unwrap();
        assert_eq!(update.revision, 5);
        assert!(update.reset);
    }
}

#[tokio::test]
async fn filtered_values_do_not_replenish_the_reconnect_budget() {
    let (transport, client) = scripted_response(|connect| async move {
        // A later connection would eventually catch up if the budget were ignored.
        let revision = if connect == 0 || connect > 2 { 5 } else { 4 };
        let frame = snapshot(revision, 1, "1").replace(
            r#""history":null,"value":"#,
            r#""history":{"group":"g","incarnation":"1"},"value":"#,
        );
        let mut reply = response(String::new());
        reply.body = Box::pin(futures_util::stream::iter([Ok(frame.into_bytes())]));
        reply
    });
    let options = SubscribeOptions {
        monotonic: true,
        max_reconnects: Some(1),
        ..Default::default()
    };
    let mut watch =
        client.subscribe::<u64>("db", "app", "list", &serde_json::Value::Null, &options);
    assert_eq!(watch.next().await.unwrap().unwrap().revision, 5);
    assert!(watch.next().await.is_none());
    assert_eq!(transport.paths.lock().unwrap().len(), 2);
}
