//! Watch wakes, clock wakes and deltas over a live node: commits wake
//! only the watches whose results they can change, declared instants and
//! clock polls refresh without commits, and subscribers that ask get
//! JSON Patch deltas against the value they hold.

mod fixtures;
#[path = "fixtures/sql_example.rs"]
mod sql_example;

use fixtures::{field, hc, obj, s};

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use flower_cluster::admission::AdmissionConfig;
use flower_cluster::network::{InProcessFactory, Registry};
use flower_cluster::node::Node;
use flower_cluster::statemachine::RuntimeFactory;
use flower_engine::engine::CallOptions;
use flower_engine::runtime::{CallKind, ClosureRuntime, HostCall};
use flower_sdk::abi::HostOp;
use flower_sdk::{Failure, Value, fail};
use flower_server::api::{AppState, serve};
use flower_server::watch::{Hub, HubEvent, HubMessage};
use tokio::sync::mpsc;

fn n(num: f64) -> Value {
    Value::Number(num)
}

/// String key of the `key` argument.
fn key_of(args: &Value) -> Result<String, Failure> {
    match field(args, "key") {
        Value::String(key) => Ok(key),
        _ => Err(fail("TYPE_MISMATCH", "needs a key")),
    }
}

/// A task's title, or null.
fn title(host: &mut dyn HostCall, key: &str) -> Result<Value, Failure> {
    match hc(host, HostOp::Get, vec![s(""), s("tasks"), s(key)])? {
        Value::Object(map) => Ok(map.get("title").cloned().unwrap_or(Value::Null)),
        _ => Ok(Value::Null),
    }
}

type Handler = Arc<
    dyn Fn(CallKind, &str, &str, &Value, &mut dyn HostCall) -> Result<Value, Failure> + Send + Sync,
>;

/// The test module. `slow` sleeps through its first evaluation, after
/// its snapshot is pinned.
fn handler(slept: Arc<AtomicBool>) -> Handler {
    Arc::new(
        move |kind: CallKind, _module: &str, name: &str, args: &Value, host: &mut dyn HostCall| {
            match (kind, name) {
                (CallKind::Mutation, "put") => {
                    let key = key_of(args)?;
                    hc(
                        host,
                        HostOp::Set,
                        vec![
                            s(""),
                            s("tasks"),
                            s(&key),
                            obj(vec![("title", field(args, "title"))]),
                        ],
                    )?;
                    Ok(s("ok"))
                }
                (CallKind::Query, "get") | (CallKind::Derived, "title") => {
                    title(host, &key_of(args)?)
                }
                (CallKind::Query, "slow") => {
                    if !slept.swap(true, Ordering::SeqCst) {
                        std::thread::sleep(Duration::from_millis(800));
                    }
                    title(host, &key_of(args)?)
                }
                (CallKind::Query, "via") => hc(
                    host,
                    HostOp::GetDerived,
                    vec![s("app"), s("title"), obj(vec![("key", field(args, "key"))])],
                ),
                (CallKind::Query, "list") => {
                    let page = hc(
                        host,
                        HostOp::Scan,
                        vec![s(""), s("tasks"), n(100.0), Value::Null],
                    )?;
                    let Value::Array(rows) = field(&page, "rows") else {
                        return Err(fail("TYPE_MISMATCH", "page rows"));
                    };
                    Ok(Value::Array(
                        rows.into_iter()
                            .map(|row| match row {
                                Value::Array(mut pair) if pair.len() == 2 => {
                                    field(&pair.remove(1), "title")
                                }
                                _ => Value::Null,
                            })
                            .collect(),
                    ))
                }
                (CallKind::Query, "gate") => {
                    let Value::Number(at) = field(args, "at") else {
                        return Err(fail("TYPE_MISMATCH", "gate needs at"));
                    };
                    let Value::Number(clock) = hc(host, HostOp::Clock, vec![])? else {
                        return Err(fail("TYPE_MISMATCH", "clock"));
                    };
                    if clock < at {
                        hc(host, HostOp::ChangesAt, vec![n(at)])?;
                    }
                    Ok(Value::Bool(clock >= at))
                }
                (CallKind::Query, "now") => hc(host, HostOp::Now, vec![]),
                _ => Err(fail("UNKNOWN_METHOD", "unknown definition")),
            }
        },
    )
}

#[derive(Clone)]
struct TestFactory {
    handler: Handler,
}

impl RuntimeFactory for TestFactory {
    fn build(
        &self,
        _db: &[u8],
        _module: &str,
        _wasm: &[u8],
        _manifest: &Value,
    ) -> Result<Box<dyn flower_engine::runtime::Runtime>, String> {
        let handler = self.handler.clone();
        Ok(Box::new(ClosureRuntime::new(
            move |kind, module, name, args, host| handler(kind, module, name, args, host),
        )))
    }
}

fn manifest() -> serde_json::Value {
    let definitions: Vec<serde_json::Value> = [
        ("put", "mutation"),
        ("get", "query"),
        ("slow", "query"),
        ("via", "query"),
        ("list", "query"),
        ("gate", "query"),
        ("now", "query"),
        ("title", "derived"),
    ]
    .into_iter()
    .map(|(name, kind)| serde_json::json!({"name": name, "kind": kind, "args": {"type": "json"}}))
    .collect();
    let aliases: Vec<serde_json::Value> = ["put", "get", "slow", "via", "list", "gate", "now"]
        .into_iter()
        .map(|name| serde_json::json!({"alias": name, "definition": name}))
        .collect();
    serde_json::json!({
        "collections": [{
            "name": "tasks",
            "key": {"type": "string"},
            "value": {"type": "object", "fields": [
                {"name": "title", "schema": {"type": "string"}, "optional": false}
            ]},
            "indexes": [],
            "references": []
        }],
        "definitions": definitions,
        "triggers": [],
        "http": aliases,
    })
}

struct Served {
    node: Arc<Node>,
    base: String,
    hub: Arc<Hub>,
    http: reqwest::Client,
}

/// Serve an initialized single node with the test module deployed and
/// `hub` built from it as the watch hub.
async fn serve_node(hub: impl FnOnce(Hub) -> Hub) -> (tempfile::TempDir, Served) {
    serve_bundle(
        hub,
        Arc::new(TestFactory {
            handler: handler(Arc::new(AtomicBool::new(false))),
        }),
        "e30=".to_owned(),
        manifest(),
    )
    .await
}

async fn serve_bundle(
    hub: impl FnOnce(Hub) -> Hub,
    factory: Arc<dyn RuntimeFactory>,
    wasm_b64: String,
    manifest: serde_json::Value,
) -> (tempfile::TempDir, Served) {
    let dir = tempfile::tempdir().unwrap();
    let registry = Registry::new();
    let node = Node::open(
        1,
        &dir.path().join("n1"),
        Arc::new(openraft::Config::default()),
        InProcessFactory::new(registry.clone()),
        factory,
    )
    .await
    .unwrap();
    // A held first read and an independent refresh must both make progress
    // even on a single-core test runner.
    let mut admission = AdmissionConfig::default();
    admission.query_workers = admission.query_workers.max(2);
    let node = node.with_admission(admission);
    registry.register(1, node.raft().clone());
    node.initialize(BTreeSet::from([1])).await.unwrap();
    for _ in 0..500 {
        if node.status().leader == Some(1) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let node = Arc::new(node);
    let hub = Arc::new(hub(Hub::new(node.clone())));
    let mut state = AppState::new(node.clone()).with_admin_token("secret".to_string());
    state.hub = hub.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(serve(listener, state));
    let http = reqwest::Client::new();
    for _ in 0..500 {
        if http.get(format!("{base}/v1/status")).send().await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let served = Served {
        node,
        base,
        hub,
        http,
    };
    served.deploy("db", wasm_b64, manifest).await;
    (dir, served)
}

impl Served {
    async fn deploy(&self, db: &str, wasm_b64: String, manifest: serde_json::Value) {
        let deployed = self
            .http
            .post(format!("{}/v1/deploy", self.base))
            .header("authorization", "Bearer secret")
            .json(&serde_json::json!({
                "db": db,
                "module": "app",
                "wasm_b64": wasm_b64,
                "manifest": manifest,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(deployed.status(), 200);
    }

    async fn put(&self, key: &str, title: &str) {
        self.put_in("db", key, title).await;
    }

    async fn put_in(&self, db: &str, key: &str, title: &str) {
        let response = self
            .http
            .post(format!("{}/v1/mutate", self.base))
            .json(&serde_json::json!({
                "db": db,
                "module": "app",
                "name": "put",
                "args": {"key": key, "title": title},
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
    }

    async fn watch(
        &self,
        name: &str,
        args: Value,
        deltas: bool,
    ) -> (HubEvent, mpsc::Receiver<HubMessage>) {
        let options = CallOptions {
            external: true,
            ..CallOptions::default()
        };
        self.hub
            .subscribe_with(b"db", "app", name, &args, &options, deltas)
            .await
            .unwrap()
    }
}

fn key(name: &str) -> Value {
    obj(vec![("key", s(name))])
}

/// The next message within `wait`, if any.
async fn next(rx: &mut mpsc::Receiver<HubMessage>, wait: Duration) -> Option<HubMessage> {
    tokio::time::timeout(wait, rx.recv()).await.ok().flatten()
}

/// The next snapshot's value as JSON, failing on anything else.
async fn snapshot(rx: &mut mpsc::Receiver<HubMessage>) -> serde_json::Value {
    match next(rx, Duration::from_secs(5)).await {
        Some(HubMessage::Snapshot(event)) => serde_json::from_slice(&event.value).unwrap(),
        other => panic!("expected a snapshot, got {other:?}"),
    }
}

#[tokio::test]
async fn commits_to_rows_a_watch_never_read_wake_nothing() {
    let (_dir, served) = serve_node(|hub| hub).await;
    served.put("a", "first").await;
    let (_, mut watch) = served.watch("get", key("a"), false).await;
    for other in ["b", "c", "d"] {
        served.put(other, "elsewhere").await;
    }
    assert_eq!(next(&mut watch, Duration::from_millis(500)).await, None);
    assert_eq!(served.hub.evaluations(), 0, "unrelated commits evaluated");
    served.put("a", "second").await;
    assert_eq!(snapshot(&mut watch).await, serde_json::json!("second"));
    assert_eq!(served.hub.evaluations(), 1);
}

#[tokio::test]
async fn derived_reads_and_scans_wake_on_what_they_cover() {
    let (_dir, served) = serve_node(|hub| hub).await;
    served.put("a", "first").await;
    let (_, mut via) = served.watch("via", key("a"), false).await;
    let (_, mut list) = served.watch("list", Value::Null, false).await;
    // A new row lands inside the scan, outside the derived value's read.
    served.put("b", "new").await;
    assert_eq!(
        snapshot(&mut list).await,
        serde_json::json!(["first", "new"])
    );
    assert_eq!(next(&mut via, Duration::from_millis(500)).await, None);
    assert_eq!(served.hub.evaluations(), 1);
    // The row the derived value read wakes it through its edges.
    served.put("a", "second").await;
    assert_eq!(snapshot(&mut via).await, serde_json::json!("second"));
    assert_eq!(
        snapshot(&mut list).await,
        serde_json::json!(["second", "new"])
    );
}

#[tokio::test]
async fn subscribers_that_ask_receive_patches_to_the_value_they_hold() {
    let (_dir, served) = serve_node(|hub| hub).await;
    let long = "a title long enough that a patch beats the whole list";
    served.put("a", long).await;
    served.put("b", long).await;
    let (first, mut patched) = served.watch("list", Value::Null, true).await;
    let (_, mut whole) = served.watch("list", Value::Null, false).await;
    served.put("c", "short").await;
    let expected = snapshot(&mut whole).await;
    assert_eq!(expected, serde_json::json!([long, long, "short"]));
    let Some(HubMessage::Delta(delta)) = next(&mut patched, Duration::from_secs(5)).await else {
        panic!("no delta");
    };
    assert_eq!(delta.base, first.id);
    let mut value: serde_json::Value = serde_json::from_slice(&first.value).unwrap();
    for operation in serde_json::from_str::<Vec<serde_json::Value>>(&delta.patch).unwrap() {
        assert_eq!(operation["op"], "add");
        let index: usize = operation["path"]
            .as_str()
            .unwrap()
            .trim_start_matches('/')
            .parse()
            .unwrap();
        value
            .as_array_mut()
            .unwrap()
            .insert(index, operation["value"].clone());
    }
    assert_eq!(value, expected);
    // The next patch names the identity the last one delivered.
    served.put("d", "more").await;
    let Some(HubMessage::Delta(next_delta)) = next(&mut patched, Duration::from_secs(5)).await
    else {
        panic!("no second delta");
    };
    assert_eq!(next_delta.base, delta.id);
}

#[tokio::test]
async fn declared_instants_refresh_without_commits() {
    let (_dir, served) = serve_node(|hub| hub).await;
    let at = flower_cluster::exec::now_ms() + 500;
    let (first, mut watch) = served
        .watch("gate", obj(vec![("at", n(at as f64))]), false)
        .await;
    assert_eq!(first.value.as_ref(), b"false");
    assert_eq!(snapshot(&mut watch).await, serde_json::json!(true));
    assert!(flower_cluster::exec::now_ms() >= at);
    // Open, it declares nothing more: no further refreshes.
    let evaluations = served.hub.evaluations();
    assert_eq!(next(&mut watch, Duration::from_millis(500)).await, None);
    assert_eq!(served.hub.evaluations(), evaluations);
}

#[tokio::test]
async fn a_registration_after_a_deadline_cannot_hide_the_change_from_an_existing_subscriber() {
    let (_dir, served) = serve_node(|hub| hub).await;
    // Keep this pump paused across the deadline, as when another entry's
    // refresh is still running. Neither subscription depends on a later write.
    let hub = Arc::new(Hub::new(served.node.clone()));
    let at = flower_cluster::exec::now_ms() + 300;
    let args = obj(vec![("at", n(at as f64))]);
    let options = CallOptions {
        external: true,
        ..CallOptions::default()
    };
    let (before, mut first) = hub
        .subscribe_with(b"db", "app", "gate", &args, &options, true)
        .await
        .unwrap();
    assert_eq!(before.value.as_ref(), b"false");
    tokio::time::sleep(Duration::from_millis(
        at.saturating_sub(flower_cluster::exec::now_ms()) + 1,
    ))
    .await;
    let (after, mut second) = hub
        .subscribe(b"db", "app", "gate", &args, &options)
        .await
        .unwrap();
    assert_eq!(after.revision, before.revision);
    assert_eq!(after.value.as_ref(), b"true");
    let (stop, signal) = tokio::sync::watch::channel(false);
    let pump = tokio::spawn(hub.run(signal));
    assert_eq!(snapshot(&mut first).await, serde_json::json!(true));
    assert!(second.try_recv().is_err());
    stop.send(true).unwrap();
    pump.await.unwrap();
}

#[tokio::test]
async fn clock_polls_refresh_on_the_poll_interval() {
    let (_dir, served) = serve_node(|hub| hub.with_poll_interval(Duration::from_millis(100))).await;
    let (first, mut watch) = served.watch("now", Value::Null, false).await;
    let mut last: serde_json::Value = serde_json::from_slice(&first.value).unwrap();
    for _ in 0..3 {
        let now = snapshot(&mut watch).await;
        assert!(now.as_f64().unwrap() > last.as_f64().unwrap());
        last = now;
    }
}

#[tokio::test]
async fn a_subscribers_deadline_bounds_its_first_snapshot_only() {
    // The request's deadline (`x-flower-timeout-ms`) is the subscribing
    // request's: refreshes after it, for this subscriber or any sharing
    // its entry, run without it.
    let (_dir, served) = serve_node(|hub| hub).await;
    served.put("a", "first").await;
    let options = CallOptions {
        external: true,
        deadline: Some(std::time::Instant::now() + Duration::from_millis(300)),
        ..CallOptions::default()
    };
    let (first, mut watch) = served
        .hub
        .subscribe_with(b"db", "app", "get", &key("a"), &options, false)
        .await
        .unwrap();
    assert_eq!(first.value.as_ref(), br#""first""#);
    let (_, mut sharing) = served.watch("get", key("a"), false).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    served.put("a", "second").await;
    assert_eq!(snapshot(&mut watch).await, serde_json::json!("second"));
    assert_eq!(snapshot(&mut sharing).await, serde_json::json!("second"));
}

#[tokio::test]
async fn watches_read_the_members_clock_not_a_pinned_one() {
    // A gateway may pin a call's clock; a watch outlives the call, so
    // it reads the member's clock, or a clock-reading query would never
    // change and a token never expire.
    let (_dir, served) = serve_node(|hub| hub.with_poll_interval(Duration::from_millis(100))).await;
    let pinned = 1_000u64;
    let options = CallOptions {
        external: true,
        timestamp_ms: Some(pinned),
        ..CallOptions::default()
    };
    let (first, mut watch) = served
        .hub
        .subscribe_with(b"db", "app", "now", &Value::Null, &options, false)
        .await
        .unwrap();
    let first: f64 = serde_json::from_slice(&first.value).unwrap();
    assert!(first > pinned as f64, "{first}");
    let later = snapshot(&mut watch).await.as_f64().unwrap();
    assert!(later > first, "{later} after {first}");
}

#[tokio::test]
async fn shared_watch_releases_the_departing_subscribers_numeric_input() {
    let (_dir, served) = serve_node(|hub| hub).await;
    let raw: Arc<str> = r#"{"key":"a","n":1.9999999999999999999}"#.into();
    let source = Arc::downgrade(&raw);
    let other: Arc<str> = "1.9999999999999999999".into();
    let unrelated = Arc::downgrade(&other);
    let (args, pending) = flower_protocol::json::parse_args(raw.as_bytes()).unwrap();
    assert!(pending);
    let options = CallOptions {
        external: true,
        numeric_inputs: [(b"db".to_vec(), raw), (b"other".to_vec(), other)].into(),
        ..CallOptions::default()
    };
    let (_, first) = served
        .hub
        .subscribe(b"db", "app", "get", &args, &options)
        .await
        .unwrap();
    let (_, mut remaining) = served.watch("get", args, false).await;
    drop(options);
    assert!(unrelated.upgrade().is_none());
    drop(first);
    served.put("a", "still subscribed").await;
    assert_eq!(snapshot(&mut remaining).await, "still subscribed");
    assert!(source.upgrade().is_none());
}

#[tokio::test]
async fn the_hub_bounds_what_its_watches_hold() {
    // Each watch holds its arguments and credentials (up to a request's
    // 2 MiB); the hub holds a bounded total and refuses past it, as an
    // overload to retry once watches end.
    let (_dir, served) = serve_node(|hub| hub.with_max_retained_bytes(8 * 1024)).await;
    served.put("a", "first").await;
    let heavy = CallOptions {
        external: true,
        credentials: Some(obj(vec![("token", s(&"x".repeat(3_000)))])),
        ..CallOptions::default()
    };
    let args = key("a");
    let subscribe = || {
        served
            .hub
            .subscribe_with(b"db", "app", "get", &args, &heavy, false)
    };
    let (_, one) = subscribe().await.unwrap();
    let (_, _two) = subscribe().await.unwrap();
    let refused = subscribe().await.unwrap_err();
    assert!(
        matches!(refused, flower_cluster::node::NodeError::Overloaded { .. }),
        "{refused:?}"
    );
    // A watch that ends gives its bytes back once the hub drops it, at
    // its next delivery.
    drop(one);
    served.put("a", "second").await;
    let mut admitted = false;
    for _ in 0..50 {
        if subscribe().await.is_ok() {
            admitted = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(admitted);
}

#[tokio::test]
async fn commits_handled_before_a_subscriber_registers_still_reach_it() {
    let (_dir, served) = serve_node(|hub| hub).await;
    served.put("a", "first").await;
    let hub = served.hub.clone();
    let subscribing = tokio::spawn(async move {
        let options = CallOptions {
            external: true,
            ..CallOptions::default()
        };
        hub.subscribe_with(b"db", "app", "slow", &key("a"), &options, false)
            .await
            .unwrap()
    });
    // Commit while the first evaluation sleeps on its pinned snapshot;
    // the hub handles the notice before the subscriber registers.
    tokio::time::sleep(Duration::from_millis(200)).await;
    served.put("a", "second").await;
    let (first, mut watch) = subscribing.await.unwrap();
    assert_eq!(first.value.as_ref(), br#""first""#);
    assert_eq!(snapshot(&mut watch).await, serde_json::json!("second"));
}

#[tokio::test]
async fn registration_straddling_a_commit_notice_overrun_catches_up() {
    // Pin the first application view across the pump's recovery scan.
    let (pinned, captured) = tokio::sync::oneshot::channel();
    let (release, resume) = std::sync::mpsc::channel();
    let gate = std::sync::Mutex::new(Some((pinned, resume)));
    let app = handler(Arc::new(AtomicBool::new(true)));
    let blocking: Handler = Arc::new(move |kind, module, name, args, host| {
        if kind == CallKind::Query
            && name == "slow"
            && let Some((pinned, resume)) = gate.lock().unwrap().take()
        {
            pinned.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(30)).unwrap();
        }
        app(kind, module, name, args, host)
    });
    let (_dir, served) = serve_bundle(
        |hub| hub,
        Arc::new(TestFactory { handler: blocking }),
        "e30=".to_owned(),
        manifest(),
    )
    .await;
    served
        .deploy("traffic", "e30=".to_owned(), manifest())
        .await;
    served.put("a", "initial").await;
    let hub = Arc::new(Hub::new(served.node.clone()));
    let (_, mut witness) = hub
        .subscribe(b"traffic", "app", "get", &key("a"), &CallOptions::default())
        .await
        .unwrap();
    let registering = tokio::spawn({
        let hub = hub.clone();
        async move {
            hub.subscribe_with(
                b"db",
                "app",
                "slow",
                &key("a"),
                &CallOptions::default(),
                true,
            )
            .await
            .unwrap()
        }
    });
    captured.await.unwrap();
    served.put("a", "changed").await;
    // Overflow the node's 64-notice channel before starting the pump.
    // Surviving notices belong exclusively to another database.
    for i in 0..70 {
        served.put_in("traffic", "a", &i.to_string()).await;
    }
    let (stop, signal) = tokio::sync::watch::channel(false);
    let pump = tokio::spawn(hub.run(signal));
    assert_eq!(snapshot(&mut witness).await, serde_json::json!("69"));
    release.send(()).unwrap();
    let (initial, mut rx) = registering.await.unwrap();
    assert_eq!(initial.value.as_ref(), br#""initial""#);
    assert_eq!(snapshot(&mut rx).await, serde_json::json!("changed"));
    stop.send(true).unwrap();
    pump.await.unwrap();
}

#[tokio::test]
async fn stopping_the_hub_ends_subscriptions_even_if_they_register_after_the_drain() {
    let (_dir, served) = serve_node(|hub| hub).await;
    let hub = Arc::new(Hub::new(served.node.clone()));
    let (_stop, stopped) = tokio::sync::watch::channel(true);
    hub.clone().run(stopped).await;
    // At registration an in-flight request whose first read finished after
    // shutdown sees the same closed hub as this request.
    let (_, mut rx) = hub
        .subscribe(b"db", "app", "get", &key("a"), &CallOptions::default())
        .await
        .unwrap();
    assert!(
        matches!(rx.try_recv(), Ok(HubMessage::Error { status: 503, ref code, .. }) if code == "shutdown")
    );
    assert!(matches!(
        rx.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
    assert_eq!(hub.keys().await, 0);
}

#[tokio::test]
async fn sse_streams_carry_identities_and_patches_when_asked() {
    let (_dir, served) = serve_node(|hub| hub).await;
    let long = "a title long enough that a patch beats the whole list";
    served.put("a", long).await;
    let args: serde_json::Value = serde_json::from_slice(b"null").unwrap();
    let open = |deltas: bool, envelope: Option<u8>| {
        let mut body = serde_json::json!({
            "db": "db", "module": "app", "name": "list", "args": args, "deltas": deltas
        });
        if let Some(version) = envelope {
            body["watch_envelope"] = version.into();
        }
        served
            .http
            .post(format!("{}/v1/watch", served.base))
            .json(&body)
            .send()
    };
    let mut patched = open(true, None).await.unwrap();
    let mut whole = open(false, Some(2)).await.unwrap();
    assert_eq!(patched.headers()["content-type"], "text/event-stream");
    assert_eq!(
        whole.headers()["content-type"],
        "text/event-stream; flower-envelope=2"
    );
    // Read until the initial snapshot arrived on both.
    let mut patched_text = String::new();
    let mut whole_text = String::new();
    for (response, text) in [
        (&mut patched, &mut patched_text),
        (&mut whole, &mut whole_text),
    ] {
        while !text.contains("\n\n") {
            let chunk = tokio::time::timeout(Duration::from_secs(5), response.chunk())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            text.push_str(&String::from_utf8_lossy(&chunk));
        }
        assert!(text.contains("event: snapshot"), "{text}");
        assert!(text.contains("\"id\":"), "{text}");
    }
    served.put("b", long).await;
    for (response, text, event) in [
        (&mut patched, &mut patched_text, "event: patch"),
        (&mut whole, &mut whole_text, "event: snapshot"),
    ] {
        while text.matches("\n\n").count() < 2 {
            let chunk = tokio::time::timeout(Duration::from_secs(5), response.chunk())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            text.push_str(&String::from_utf8_lossy(&chunk));
        }
        let second = text.split("\n\n").nth(1).unwrap();
        assert!(second.contains(event), "{text}");
    }
    assert!(patched_text.contains("\"base\":"), "{patched_text}");
    let activity: serde_json::Value = served
        .http
        .get(format!("{}/v1/admin/activity", served.base))
        .bearer_auth("secret")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let watches = &activity["watches"];
    assert_eq!(watches["active"], 2);
    assert_eq!(watches["updates"], 4);
    for stream in watches["entries"].as_array().unwrap() {
        assert_eq!(stream["updates"], 2);
    }
}

#[tokio::test]
async fn establishing_history_sends_a_full_snapshot_even_when_the_value_and_revision_hold() {
    let (_dir, served) =
        serve_node(|hub| hub.with_reauthorize_interval(Duration::from_millis(100))).await;
    served.put("a", &"long title ".repeat(20)).await;
    let mut stream = served
        .http
        .post(format!("{}/v1/watch", served.base))
        .json(
            &serde_json::json!({"db":"db","module":"app","name":"list","args":null,"deltas":true}),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    async fn frame(stream: &mut reqwest::Response, kind: &str) -> serde_json::Value {
        let event = fixtures::read_dispatch(stream).await;
        assert!(event.starts_with(&format!("event: {kind}\n")), "{event}");
        let json = event
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .unwrap();
        serde_json::from_str(json).unwrap()
    }
    let initial = frame(&mut stream, "snapshot").await;
    assert!(initial["history"].is_null());
    let incarnation = served.node.establish_incarnation().await.unwrap();
    let established = frame(&mut stream, "snapshot").await;
    assert_eq!(initial["revision"], established["revision"]);
    assert_eq!(initial["value"], established["value"]);
    assert_ne!(initial["id"], established["id"]);
    let history: flower_protocol::WatchHistory =
        serde_json::from_value(established["history"].clone()).unwrap();
    assert_eq!(history.group, served.node.group().to_string());
    assert_eq!(history.incarnation.0, incarnation);
    served.put("b", "next").await;
    assert_eq!(frame(&mut stream, "patch").await["base"], established["id"]);
}

/// A separate owner's subscription witnesses the unrelated commit before the shared parent is renamed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreign_key_joins_follow_parents_and_rights() {
    use base64::Engine as _;
    use flower_cluster::wasm::WasmFactory;
    use flower_engine::runtime::wasm::WasmBackend;
    use serde_json::{Value as Json, json};

    let wasm = sql_example::wasm();
    let mut guest = WasmBackend::new().unwrap();
    guest.register("app", &wasm).unwrap();
    let manifest = flower_engine::json::render(&guest.manifest("app").unwrap()).unwrap();
    drop(guest);
    let (_dir, served) = serve_bundle(
        |hub| hub,
        Arc::new(WasmFactory::default()),
        base64::engine::general_purpose::STANDARD.encode(wasm),
        serde_json::from_slice(&manifest).unwrap(),
    )
    .await;

    let write = |subject: &str, name, args| {
        let request = served
            .http
            .post(format!("{}/v1/mutate", served.base))
            .bearer_auth("secret")
            .json(&json!({"db":"db","module":"app","name":name,"args":args,
                "principal":{"subject":subject}}));
        async move {
            let response = request.send().await.unwrap();
            let status = response.status();
            assert!(
                status.is_success(),
                "{status}: {}",
                response.text().await.unwrap()
            );
        }
    };
    let project = |id, name, shared: bool| json!({"id":id, "project":{"owner":"ada", "shared":shared, "show_name":true, "name":name}});
    let task = |project: Option<&str>| json!({"id":"t", "task":{"title":"Draft","owner":"ada","project":project}});
    struct Snapshots {
        response: reqwest::Response,
        pending: Vec<u8>,
    }
    let open = |name: &str, owner: &str, principal: Option<&str>, deltas: bool| {
        let mut call = json!({"db":"db","module":"app","name":name,"args":{"owner":owner,"limit":10},"deltas":deltas});
        if let Some(subject) = principal {
            call["principal"] = json!({"subject":subject});
        }
        let request = served
            .http
            .post(format!("{}/v1/watch", served.base))
            .bearer_auth("secret")
            .json(&call);
        async move {
            let response = request.send().await.unwrap().error_for_status().unwrap();
            Snapshots {
                response,
                pending: Vec::new(),
            }
        }
    };
    async fn frame(stream: &mut Snapshots) -> (String, Json) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(end) = stream.pending.windows(2).position(|pair| pair == b"\n\n") {
                    let frame: Vec<_> = stream.pending.drain(..end + 2).collect();
                    let frame = std::str::from_utf8(&frame).unwrap();
                    if frame
                        .lines()
                        .all(|line| line.is_empty() || line.starts_with(':'))
                    {
                        continue;
                    }
                    let kind = frame
                        .lines()
                        .find_map(|line| line.strip_prefix("event: "))
                        .unwrap();
                    let data = frame
                        .lines()
                        .find_map(|line| line.strip_prefix("data: "))
                        .unwrap();
                    return (kind.to_owned(), serde_json::from_str(data).unwrap());
                }
                let chunk = stream.response.chunk().await.unwrap().expect("watch ended");
                stream.pending.extend_from_slice(&chunk);
            }
        })
        .await
        .expect("watch frame")
    }
    async fn rows(stream: &mut Snapshots) -> Json {
        let (kind, body) = frame(stream).await;
        assert_eq!(kind, "snapshot");
        body["value"].clone()
    }
    let named = |name: &str| json!([{"task_title":"Draft", "project_name":name}]);
    write("ada", "put_project", project("p", "Original", true)).await;
    write("ada", "put_project", project("unread", "Other", true)).await;
    write("ada", "put_task", task(None)).await;
    write(
        "bea",
        "put_task",
        json!({"id":"witness","task":{"title":"Draft","owner":"bea","project":"unread"}}),
    )
    .await;
    let mut anon = open("project_tasks", "ada", None, false).await;
    let mut owner = open("project_tasks", "ada", Some("ada"), false).await;
    let mut left_anon = open("all_project_tasks", "ada", None, false).await;
    let mut left_owner = open("all_project_tasks", "ada", Some("ada"), false).await;
    let mut witness = open("project_tasks", "bea", Some("bea"), false).await;
    let unmatched = json!([{"task_title":"Draft", "project_name":null}]);
    assert_eq!(rows(&mut anon).await, json!([]));
    assert_eq!(rows(&mut owner).await, json!([]));
    assert_eq!(rows(&mut left_anon).await, unmatched);
    assert_eq!(rows(&mut left_owner).await, unmatched);
    assert_eq!(rows(&mut witness).await, named("Other"));

    write("ada", "put_task", task(Some("p"))).await;
    for stream in [&mut anon, &mut owner, &mut left_anon, &mut left_owner] {
        assert_eq!(rows(stream).await, named("Original"));
    }

    // The hub publishes a batch under its entry lock. Acquiring it after the
    // expected snapshots includes every evaluation in that completed batch.
    let completed_evaluations = || async {
        assert_eq!(served.hub.keys().await, 5);
        served.hub.evaluations()
    };
    let before = completed_evaluations().await;
    write("ada", "put_project", project("unread", "Changed", true)).await;
    assert_eq!(rows(&mut witness).await, named("Changed"));
    let after_unrelated = completed_evaluations().await;
    assert_eq!(after_unrelated - before, 1);
    write("ada", "put_project", project("p", "Renamed", true)).await;
    for stream in [&mut anon, &mut owner, &mut left_anon, &mut left_owner] {
        assert_eq!(rows(stream).await, named("Renamed"));
    }
    assert_eq!(completed_evaluations().await - after_unrelated, 4);

    write("ada", "put_project", project("p", "Private", false)).await;
    assert_eq!(rows(&mut anon).await, json!([]));
    assert_eq!(rows(&mut left_anon).await, unmatched);
    assert_eq!(rows(&mut owner).await, named("Private"));
    assert_eq!(rows(&mut left_owner).await, named("Private"));
    write("ada", "put_project", project("p", "Restored", true)).await;
    for stream in [&mut anon, &mut owner, &mut left_anon, &mut left_owner] {
        assert_eq!(rows(stream).await, named("Restored"));
    }

    let title = "Draft".repeat(90);
    write(
        "ada",
        "put_task",
        json!({
            "id":"t", "task":{"title":title,"owner":"ada","project":"p"}
        }),
    )
    .await;
    let visible = json!([{"task_title":title, "project_name":"Restored"}]);
    let mut delta_anon = open("all_project_tasks", "ada", None, true).await;
    let mut delta_owner = open("all_project_tasks", "ada", Some("ada"), true).await;
    for stream in [
        &mut left_anon,
        &mut left_owner,
        &mut delta_anon,
        &mut delta_owner,
    ] {
        assert_eq!(rows(stream).await, visible);
    }

    // One write changes the owner's field and masks it for anonymous readers.
    write(
        "ada",
        "put_project",
        json!({
            "id":"p", "project":{"owner":"ada","shared":true,"show_name":false,"name":"Owner only"}
        }),
    )
    .await;
    assert_eq!(rows(&mut left_anon).await, json!([{"task_title":title}]));
    assert_eq!(
        rows(&mut left_owner).await,
        json!([{"task_title":title,"project_name":"Owner only"}])
    );
    let (kind, masked) = frame(&mut delta_anon).await;
    assert_eq!(kind, "patch");
    assert_eq!(
        masked["patch"],
        json!([{"op":"remove","path":"/0/project_name"}])
    );
    let (kind, owner) = frame(&mut delta_owner).await;
    assert_eq!(kind, "patch");
    assert_eq!(
        owner["patch"],
        json!([{"op":"replace","path":"/0/project_name","value":"Owner only"}])
    );
}
