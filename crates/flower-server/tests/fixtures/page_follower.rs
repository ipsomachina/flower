//! An unfenced replica-local declaration is deliberately paginated here.
//! The tests use real HTTP streams and a three-voter group with cuttable links.
use super::Cluster;
use flower_cluster::statemachine::RuntimeFactory;
use flower_engine::runtime::{NativeRuntime, Runtime};
use flower_sdk::{ReadCtx, SqlBudget, SqlQuery, Value, prelude::*};
use serde_json::{Value as Json, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(FlowerType)]
pub struct Item {
    pub priority: u32,
    pub label: String,
}

#[collection(name = "items", key = String, value = Item,
    index(name = "by_priority", fields(priority), ranked))]
pub struct Items;

static ORDER: SqlQuery<(), Item> = SqlQuery::new(
    "order_by_priority",
    "SELECT priority, label FROM items ORDER BY priority, _key LIMIT 100",
    SqlBudget::new(100, 1_000_000, 1_000_000),
);

struct ReadGate {
    pinned: tokio::sync::oneshot::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}
static READ_GATE: Mutex<Option<ReadGate>> = Mutex::new(None);
static ACCESS_GATE: Mutex<Option<ReadGate>> = Mutex::new(None);

#[query(http, consistency = replica_local)]
fn window(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Item>> {
    let rows = ORDER.page(ctx, &())?;
    wait_after_read(&READ_GATE);
    Ok(rows)
}

fn wait_after_read(gate: &Mutex<Option<ReadGate>>) {
    let gate = gate.lock().unwrap().take();
    if let Some(gate) = gate {
        let _ = gate.pinned.send(());
        gate.release
            .recv_timeout(Duration::from_secs(8))
            .expect("test released read");
    }
}

#[query(http)]
fn gated(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Item>> {
    let rows = ORDER.page(ctx, &())?;
    wait_after_read(&ACCESS_GATE);
    Ok(rows)
}

#[query(http, consistency = replica_local)]
fn ordinary(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Item>> {
    ORDER.run(ctx, &())
}

#[query(http)]
fn stable(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Item>> {
    ORDER.page(ctx, &())
}

#[query(http)]
fn export_rule(ctx: &mut QueryCtx<'_, '_>, code: String) -> Result<Vec<Item>> {
    let rows = ORDER.page(ctx, &())?;
    if rows.first().is_some_and(|item| item.priority == 1) {
        return Err(flower_sdk::Failure::with_details(
            code,
            "application rule",
            Value::Bool(true),
        ));
    }
    Ok(rows)
}

#[query(http)]
fn timed(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Item>> {
    let _now = ctx.now()?;
    ORDER.page(ctx, &())
}

#[mutation(http)]
fn put(ctx: &mut MutationCtx<'_, '_>, id: String, priority: u32, label: String) -> Result<()> {
    Items::set(ctx, &id, &Item { priority, label })
}

static APP: App = App::new(&[
    &Items,
    &ORDER,
    &WINDOW,
    &ORDINARY,
    &STABLE,
    &EXPORT_RULE,
    &TIMED,
    &PUT,
]);

#[query(http)]
fn clocked(ctx: &mut QueryCtx<'_, '_>, hint: bool) -> Result<Vec<Item>> {
    let now = ctx.clock()?;
    if hint {
        ctx.changes_at(Some(now + 60_000.0))?;
    }
    ORDER.page(ctx, &())
}

fn authenticate_clock(
    ctx: &mut QueryCtx<'_, '_>,
    credentials: &Value,
    _: &flower_sdk::auth::AuthRequest,
) -> Result<Option<flower_sdk::auth::Principal>> {
    if let Value::String(token) = credentials
        && token == "with-grant"
        && Items::get(ctx, &"grant".into())?.is_some_and(|grant| grant.label == "revoked")
    {
        return Err(flower_sdk::fail("expired_credentials", "session ended"));
    }
    if let Value::String(token) = credentials
        && let Some(expiry) = token
            .strip_prefix("until:")
            .and_then(|s| s.parse::<u64>().ok())
    {
        if (ctx.clock()? as u64) < expiry {
            return Ok(Some(flower_sdk::auth::Principal::new(
                "reader".into(),
                None,
                None,
            )?));
        }
        return Err(flower_sdk::fail("expired_credentials", "session ended"));
    }
    if let Value::String(token) = credentials
        && token.starts_with("clock")
    {
        let now = ctx.clock()?;
        if token == "clock-with-hint" {
            ctx.changes_at(Some(now + 60_000.0))?;
        }
    }
    Ok(None)
}

static CLOCK_AUTH: flower_sdk::auth::Authorization = flower_sdk::auth::Authorization {
    authenticate: flower_sdk::auth::Authentication::Callback(authenticate_clock),
    default: flower_sdk::auth::Access::Public,
    sessions: flower_sdk::auth::Access::Public,
    methods: &[],
};
static CLOCK_APP: App = App::new(&[&Items, &ORDER, &STABLE, &GATED, &CLOCKED, &PUT, &CLOCK_AUTH]);

struct Factory;
impl RuntimeFactory for Factory {
    fn build(
        &self,
        _: &[u8],
        module: &str,
        _: &[u8],
        _: &Value,
    ) -> std::result::Result<Box<dyn Runtime>, String> {
        Ok(Box::new(NativeRuntime::new(if module == "clock_calls" {
            &CLOCK_APP
        } else {
            &APP
        })))
    }
}

async fn write(http: &reqwest::Client, base: &str, id: &str, priority: u32, label: &str) -> u64 {
    let response: Json = http
        .post(format!("{base}/v1/mutate"))
        .json(&json!({
            "db":"db","module":"app","name":"put","args":{"id":id,"priority":priority,"label":label}
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(response["ok"], true, "{response}");
    response["revision"].as_u64().unwrap()
}

struct Stream {
    response: reqwest::Response,
    pending: Vec<u8>,
}
impl Stream {
    async fn frame(&mut self) -> (String, Json) {
        tokio::time::timeout(Duration::from_secs(12), async {
            loop {
                if let Some(end) = self.pending.windows(2).position(|w| w == b"\n\n") {
                    let bytes: Vec<_> = self.pending.drain(..end + 2).collect();
                    let text = std::str::from_utf8(&bytes).unwrap();
                    if let Some(event) = text.lines().find_map(|s| s.strip_prefix("event: ")) {
                        let data = text.lines().find_map(|s| s.strip_prefix("data: ")).unwrap();
                        return (event.into(), serde_json::from_str(data).unwrap());
                    }
                } else {
                    self.pending.extend(
                        self.response
                            .chunk()
                            .await
                            .unwrap()
                            .expect("frame before end"),
                    );
                }
            }
        })
        .await
        .expect("watch produced a frame")
    }
}

fn watch(http: &reqwest::Client, base: &str, size: u32) -> reqwest::RequestBuilder {
    http.post(format!("{base}/v1/watch-page")).json(&json!({
        "db":"db","module":"app","name":"window","args":{},
        "mode":"numbered", "page":1,"page_size":size,"watch_envelope":2
    }))
}

async fn open(request: reqwest::RequestBuilder) -> Stream {
    let response = request.send().await.unwrap();
    let status = response.status();
    if !status.is_success() {
        panic!("watch open: {status} {}", response.text().await.unwrap());
    }
    Stream {
        response,
        pending: Vec::new(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pages_recover_the_registration_gap_and_end_on_loss_of_authority() {
    let cluster = Cluster::start_with(Arc::new(Factory)).await;
    let leader = cluster.leader().await;
    let follower = cluster.follower().await;
    assert_ne!(
        cluster.nodes[leader].establish_incarnation().await.unwrap(),
        0
    );
    let follower_url = &cluster.bases[follower];
    let manifest = NativeRuntime::new(&APP).manifest().unwrap();
    let deployment = cluster.nodes[leader]
        .deploy(b"db", "app", [27; 32], b"", &manifest)
        .await
        .unwrap();
    assert!(
        matches!(
            deployment.outcome,
            flower_cluster::types::ResponseOutcome::Value(_)
        ),
        "{deployment:?}"
    );
    let http = reqwest::Client::new();
    write(&http, &cluster.bases[leader], "b", 1, "behind").await;
    let initial = write(&http, &cluster.bases[leader], "a", 0, "opening").await;
    // A clamped request stays authorized until handoff. Hold the HTTP body
    // unpolled to model a transport that has no window to accept the frame.
    let isolated = flower_server::api::AppState::new(cluster.nodes[follower].clone());
    let charged = isolated.hub.clone();
    use tower::ServiceExt as _;
    let held = flower_server::api::router(isolated)
        .oneshot(
            axum::http::Request::post("/v1/watch-page")
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    json!({
                        "db":"db","module":"app","name":"window","args":{},
                        "mode":"numbered","page_size":25,"page":100
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(held.status(), 200);
    assert!(charged.limits().retained_bytes() >= flower_protocol::pagination::MAX_PAGE_BYTES);
    drop(held);
    assert_eq!(charged.limits().retained_bytes(), 0);
    // A one-shot response retains bytes in the node's admission budget until the
    // transport releases its last slice, even after the read slot is available.
    let serving = &cluster.nodes[follower];
    let held = flower_server::api::router(flower_server::api::AppState::new(serving.clone()))
        .oneshot(
            axum::http::Request::post("/v1/page")
                .header("content-type", "application/json")
                .body(axum::body::Body::from(
                    json!({
                        "db":"db","module":"app","name":"window","args":{},
                        "mode":"moving","page_size":25
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(held.status(), 200);
    let bytes = axum::body::to_bytes(held.into_body(), 262_144)
        .await
        .unwrap();
    let slice = bytes.slice(..1);
    let charged = serving.admission().metrics().ingress_bytes;
    assert!(charged >= bytes.len());
    drop(bytes);
    assert_eq!(serving.admission().metrics().ingress_bytes, charged);
    drop(slice);
    assert_eq!(serving.admission().metrics().ingress_bytes, 0);
    let mut existing = open(watch(&http, follower_url, 1)).await;
    assert_eq!(existing.frame().await.1["revision"], initial);

    // Keep the new opening view pinned until a different subscriber proves that
    // this same follower's pump processed the last relevant commit in the gap.
    let (pinned, reached) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    *READ_GATE.lock().unwrap() = Some(ReadGate {
        pinned,
        release: wait,
    });
    let joining = tokio::spawn(open(watch(&http, follower_url, 2)));
    tokio::time::timeout(Duration::from_secs(8), reached)
        .await
        .unwrap()
        .unwrap();
    let updated = write(&http, &cluster.bases[leader], "a", 0, "after-open").await;
    assert_eq!(existing.frame().await.1["revision"], updated);
    release.send(()).unwrap();
    let mut joined = joining.await.unwrap();
    assert_eq!(joined.frame().await.1["revision"], initial);
    let next = joined.frame().await.1;
    assert_eq!(next["revision"], updated);
    assert_eq!(next["value"]["rows"][0]["label"], "after-open");

    // An export observing the clock cannot prove stable projected output.
    let invalid = http
        .post(format!("{follower_url}/v1/page"))
        .json(&json!({
            "db":"db","module":"app","name":"timed","args":{},"mode":"export","page_size":1
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(invalid.status(), 422);
    assert_eq!(
        invalid.json::<Json>().await.unwrap()["code"],
        "page_unsupported"
    );

    drop(joined);
    let read = |base: &str, cursor: Option<&str>| {
        http.post(format!("{base}/v1/page")).json(&json!({
            "db":"db","module":"app","name":"window","args":{},
            "mode":"export", "page_size":1, "cursor":cursor
        }))
    };
    let opening: Json = read(follower_url, None)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let cursor = opening["cursor"].as_str().expect("two-row export");
    for _ in 0..2 {
        let reply: Json = read(&cluster.bases[leader], Some(cursor))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(reply["done"], true, "{reply}");
        assert_eq!(reply["rows"][0]["label"], "behind");
        assert_eq!(reply["revision"], updated);
    }
    let mut changes = tokio::task::JoinSet::new();
    for n in 0..8 {
        let client = http.clone();
        let base = cluster.bases[leader].clone();
        changes
            .spawn(async move { write(&client, &base, "b", 1, &format!("offscreen-{n}")).await });
    }
    while let Some(written) = changes.join_next().await {
        written.unwrap();
    }
    let refused = read(follower_url, Some(cursor)).send().await.unwrap();
    assert_eq!(refused.status(), 409);
    assert_eq!(
        refused.json::<Json>().await.unwrap()["code"],
        "cursor_restart"
    );
    let last = write(&http, &cluster.bases[leader], "a", 0, "last-in-burst").await;
    assert_eq!(existing.frame().await.1["revision"], last);

    let cut = cluster.nodes[follower].id();
    for node in &cluster.nodes {
        if node.id() != cut {
            cluster.registry.block(cut, node.id());
            cluster.registry.block(node.id(), cut);
        }
    }
    let final_revision = write(&http, &cluster.bases[leader], "a", 0, "during-isolation").await;
    assert_eq!(existing.frame().await.0, "error");
    let refused = watch(&http, follower_url, 2).send().await.unwrap();
    assert_eq!(refused.status(), 503);
    cluster.registry.heal();
    cluster.leader().await;
    let mut resumed = open(watch(&http, follower_url, 2)).await;
    let recovered = resumed.frame().await.1;
    assert_eq!(recovered["revision"], final_revision);
    assert_eq!(recovered["value"]["rows"][0]["label"], "during-isolation");

    // Placement writes can leave the database's business revision unchanged.
    let serving = &cluster.nodes[cluster.leader().await];
    use flower_engine::placement::PlacementCommand;
    for command in [
        PlacementCommand::Create {
            epoch: 1,
            op: "owner".into(),
        },
        PlacementCommand::Freeze {
            epoch: 1,
            op: "move".into(),
        },
    ] {
        serving.place(b"db", command).await.unwrap().unwrap();
    }
    let (kind, refusal) = resumed.frame().await;
    assert_eq!(kind, "error");
    assert_eq!(refusal["code"], flower_engine::placement::PARTITION_MOVING);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn idle_page_requires_quorum_even_with_its_previous_leader_reachable() {
    let cluster = Cluster::start_with_voters(Arc::new(Factory), 5).await;
    let leader = cluster.leader().await;
    let follower = cluster.follower().await;
    let serving = &cluster.nodes[leader];
    assert_ne!(serving.establish_incarnation().await.unwrap(), 0);
    let manifest = NativeRuntime::new(&APP).manifest().unwrap();
    let deployed = serving
        .deploy(b"db", "app", [28; 32], b"", &manifest)
        .await
        .unwrap();
    assert!(matches!(
        deployed.outcome,
        flower_cluster::types::ResponseOutcome::Value(_)
    ));

    let client = reqwest::Client::new();
    let url = &cluster.bases[follower];
    let mut stream = open(client.post(format!("{url}/v1/watch-page")).json(&json!({
        "db":"db","module":"app","name":"stable","args":{},
        "mode":"numbered", "page":1,"page_size":25
    })))
    .await;
    assert_eq!(stream.frame().await.1["value"]["total"], 0);
    let minority = [serving.id(), cluster.nodes[follower].id()];
    for local in minority {
        for other in cluster
            .nodes
            .iter()
            .map(|n| n.id())
            .filter(|id| !minority.contains(id))
        {
            cluster.registry.block(local, other);
            cluster.registry.block(other, local);
        }
    }
    // The follower and old leader can still exchange heartbeats. No business
    // write or clock-dependent query wakes this page to expose the lost quorum.
    let (kind, problem) = stream.frame().await;
    assert_eq!(kind, "error", "{problem}");
    assert_eq!(problem["problem"]["status"], 503, "{problem}");
    drop(stream);
    // Activity counts the first model once. Closing the connection after a
    // quorum failure retires exactly one stream without publishing another model.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let activity: Json = client
                .get(format!("{url}/v1/admin/activity"))
                .bearer_auth("secret")
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            let watched = &activity["watches"];
            if watched["active"] == 0 {
                assert_eq!(watched["ended"], 1, "{watched}");
                assert_eq!(watched["updates"], 1, "{watched}");
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("monitor retired the page stream");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cursor_failures_keep_their_origin_across_http() {
    let cluster = Cluster::start_with(Arc::new(Factory)).await;
    let leader = cluster.leader().await;
    let node = &cluster.nodes[leader];
    let base = &cluster.bases[leader];
    assert_ne!(node.establish_incarnation().await.unwrap(), 0);
    let manifest = NativeRuntime::new(&APP).manifest().unwrap();
    let deployed = node
        .deploy(b"db", "app", [63; 32], b"", &manifest)
        .await
        .unwrap();
    assert!(matches!(
        deployed.outcome,
        flower_cluster::types::ResponseOutcome::Value(_)
    ));
    let http = reqwest::Client::new();
    write(&http, base, "a", 0, "opening").await;
    write(&http, base, "b", 1, "next").await;
    let page = |mode: &str, name: &str, args: &Json, cursor: &Json| {
        http.post(format!("{base}/v1/page")).json(&json!({
            "db":"db", "module":"app", "name": name, "args": args,
            "mode":mode, "page_size":1, "cursor":cursor
        }))
    };
    let discovery = http
        .get(format!("{base}/v1/protocol"))
        .send()
        .await
        .unwrap()
        .json::<Json>()
        .await
        .unwrap();
    let capabilities = discovery["capabilities"].as_array().unwrap();
    for capability in ["read_tokens", "causal_read_ack", "sql_pagination"] {
        assert!(capabilities.contains(&json!(capability)));
    }
    // A caller asking for a causal log position must not receive an
    // unacknowledged lower bound as a successful read or stream.
    let floor = node
        .read_token(b"db", 0, 0)
        .await
        .unwrap()
        .unwrap()
        .encode()
        .unwrap();
    for endpoint in ["page", "watch-page"] {
        let response = http
            .post(format!("{base}/v1/{endpoint}"))
            .header(flower_protocol::AT_LEAST_HEADER, &floor)
            .json(&json!({"db":"db","module":"app","name":"stable","args":{},
                "mode":"numbered","page_size":25,"page":1}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 400);
        let error = response.json::<Json>().await.unwrap();
        assert_eq!(error["code"], "bad_request");
        assert_eq!(error["problem"]["origin"], "protocol");
        assert_eq!(error["problem"]["execution"], "not_started");
        assert_eq!(error["problem"]["retryable"], false);
    }
    for code in [
        "cursor_restart",
        "cursor_expired",
        "SQL_PAGE_UNSUPPORTED",
        "page_unsupported",
        "page_budget",
        "overloaded",
        "quorum",
        flower_engine::placement::PARTITION_MOVED,
    ] {
        let args = json!({"code":code});
        let first: Json = page("export", "export_rule", &args, &Json::Null)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(first["cursor"].is_string());
        let next = page("export", "export_rule", &args, &first["cursor"])
            .send()
            .await
            .unwrap();
        assert_eq!(next.status(), 422);
        let body: Json = next.json().await.unwrap();
        assert_eq!(body["code"], code);
        assert_eq!(body["details"], true);
        assert_eq!(body["problem"]["origin"], "application");
        assert_eq!(body["problem"]["execution"], "decided");
        assert_eq!(body["problem"]["retryable"], false);
    }

    let first: Json = page("moving", "stable", &json!({}), &Json::Null)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let replacement = node
        .deploy(b"db", "app", [64; 32], b"", &manifest)
        .await
        .unwrap();
    assert!(matches!(
        replacement.outcome,
        flower_cluster::types::ResponseOutcome::Value(_)
    ));
    let next = page("moving", "stable", &json!({}), &first["cursor"])
        .send()
        .await
        .unwrap();
    assert_eq!(next.status(), 409);
    let body: Json = next.json().await.unwrap();
    assert_eq!(body["code"], "cursor_restart");
    assert_eq!(body["problem"]["origin"], "host");

    let watch = |name: &str, args: Json| {
        http.post(format!("{base}/v1/watch-page")).json(&json!({
            "db":"db", "module":"app", "name":name, "args":args,
            "mode":"numbered", "page_size":1, "page":1
        }))
    };
    let mut business = open(watch("export_rule", json!({"code":"quorum"}))).await;
    assert_eq!(business.frame().await.0, "snapshot");
    write(&http, base, "a", 2, "behind the page").await;
    let (kind, problem) = business.frame().await;
    assert_eq!(kind, "error");
    assert_eq!(problem["code"], "quorum");
    assert_eq!(problem["problem"]["origin"], "application");
    assert_eq!(problem["problem"]["status"], 422);
    assert_eq!(problem["details"], true);

    let mut large = open(watch("stable", json!({}))).await;
    assert_eq!(large.frame().await.0, "snapshot");
    write(
        &http,
        base,
        "b",
        1,
        &"x".repeat(flower_protocol::pagination::MAX_PAGE_BYTES),
    )
    .await;
    let (kind, problem) = large.frame().await;
    assert_eq!(kind, "error");
    assert_eq!(problem["code"], "page_budget");
    assert_eq!(problem["problem"]["origin"], "host");
    assert!(problem.get("rows").is_none());
    let refused = page("moving", "stable", &json!({}), &Json::Null)
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), 422);
    let problem: Json = refused.json().await.unwrap();
    assert_eq!(problem["code"], "page_budget");
    assert_eq!(problem["problem"]["origin"], "host");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn export_rechecks_query_and_authorization_clock_reads_after_warm_numbered_calls() {
    let cluster =
        Cluster::start_with_reauthorization(Arc::new(Factory), 3, Some(Duration::from_millis(70)))
            .await;
    let leader = cluster.leader().await;
    let node = &cluster.nodes[leader];
    assert_ne!(node.establish_incarnation().await.unwrap(), 0);
    let manifest = NativeRuntime::new(&CLOCK_APP).manifest().unwrap();
    let deployed = node
        .deploy(b"db", "clock_calls", [65; 32], b"", &manifest)
        .await
        .unwrap();
    assert!(matches!(
        deployed.outcome,
        flower_cluster::types::ResponseOutcome::Value(_)
    ));

    let client = reqwest::Client::new();
    let endpoint = format!("{}/v1/page", cluster.bases[leader]);
    for (name, args, credentials, refused) in [
        ("stable", json!({}), "stable", false),
        ("stable", json!({}), "clock", true),
        ("stable", json!({}), "clock-with-hint", true),
        ("clocked", json!({"hint":false}), "stable", true),
        ("clocked", json!({"hint":true}), "stable", true),
    ] {
        let mut call = json!({"db":"db","module":"clock_calls","name":name,"args":args,
                              "credentials":credentials,"mode":"numbered","page_size":1,"page":1});
        let warm = client.post(&endpoint).json(&call).send().await.unwrap();
        assert_eq!(warm.status(), 200, "{name}/{credentials}");
        call["mode"] = json!("export");
        call.as_object_mut().unwrap().remove("page");
        let page = client.post(&endpoint).json(&call).send().await.unwrap();
        let status = page.status();
        let body: Json = page.json().await.unwrap();
        if refused {
            assert_eq!(status, 422, "{name}/{credentials}: {body}");
            assert_eq!(body["code"], "page_unsupported");
            assert_eq!(body["problem"]["origin"], "host");
            assert_eq!(body["problem"]["execution"], "unknown");
            assert!(body.get("rows").is_none());
        } else {
            assert_eq!(status, 200, "{body}");
            assert_eq!(body["done"], true);
        }
    }

    // A hook can use the clock without publishing an expiry hint. Each page
    // decision is fresh, including an idle stream's periodic reauthorization.
    let expires = flower_cluster::exec::now_ms() + 2_500;
    let mut call = json!({"db":"db","module":"clock_calls","name":"stable","args":{},
                         "credentials":format!("until:{expires}"),"mode":"numbered","page_size":1,"page":1});
    let mut export = call.clone();
    export["mode"] = json!("export");
    export.as_object_mut().unwrap().remove("page");
    let still_authorized = client.post(&endpoint).json(&export).send().await.unwrap();
    assert_eq!(still_authorized.status(), 422);
    let problem: Json = still_authorized.json().await.unwrap();
    assert_eq!(problem["code"], "page_unsupported");
    // Keep an initially clamped snapshot inside the HTTP body without polling
    // it. Both sessions expire together, and the hub must discard that snapshot.
    use tower::ServiceExt as _;
    let mut isolated = flower_server::api::AppState::new(node.clone());
    isolated.hub = Arc::new(
        flower_server::watch::Hub::new(node.clone())
            .with_reauthorize_interval(Duration::from_millis(70)),
    );
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let pump = tokio::spawn(isolated.hub.clone().run(stopped));
    let registration = isolated.hub.clone();
    let mut clamped = call.clone();
    clamped["page"] = json!(9);
    let pending = flower_server::api::router(isolated)
        .oneshot(
            axum::http::Request::post("/v1/watch-page")
                .header("content-type", "application/json")
                .body(axum::body::Body::from(clamped.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pending.status(), 200);
    let mut stream = open(
        client
            .post(format!("{}/v1/watch-page", cluster.bases[leader]))
            .json(&call),
    )
    .await;
    assert_eq!(stream.frame().await.0, "snapshot");
    let (kind, refusal) = stream.frame().await;
    assert_eq!(kind, "error");
    assert_eq!(refusal["problem"]["status"], 403, "{refusal}");
    tokio::time::timeout(Duration::from_secs(5), async {
        while registration.keys().await != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("pending page was reauthorized and retired");
    let bytes = axum::body::to_bytes(pending.into_body(), 262_144)
        .await
        .unwrap();
    let wire = std::str::from_utf8(&bytes).unwrap();
    assert!(
        wire.contains("event: error") && wire.contains(r#""status":403"#),
        "{wire}"
    );
    assert!(!wire.contains("event: snapshot"));
    stop.send(true).unwrap();
    pump.await.unwrap();
    for mode in ["numbered", "moving", "export"] {
        call["mode"] = json!(mode);
        if mode != "numbered" {
            call.as_object_mut().unwrap().remove("page");
        }
        let result = client.post(&endpoint).json(&call).send().await.unwrap();
        assert_eq!(result.status(), 403, "{mode}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registration_rejects_an_opening_snapshot_with_already_invalidated_access() {
    let cluster = Cluster::start_with(Arc::new(Factory)).await;
    let leader = cluster.leader().await;
    let node = &cluster.nodes[leader];
    let base = &cluster.bases[leader];
    assert_ne!(node.establish_incarnation().await.unwrap(), 0);
    let manifest = NativeRuntime::new(&CLOCK_APP).manifest().unwrap();
    let deployed = node
        .deploy(b"db", "clock_calls", [71; 32], b"", &manifest)
        .await
        .unwrap();
    assert!(matches!(
        deployed.outcome,
        flower_cluster::types::ResponseOutcome::Value(_)
    ));
    let http = reqwest::Client::new();
    let mutate = |label: &str| {
        http.post(format!("{base}/v1/mutate")).json(&json!({
            "db":"db", "module":"clock_calls", "name":"put",
            "args":{"id":"grant","priority":0,"label":label}
        }))
    };
    mutate("private")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let watch = |name: &str, credentials: &str| {
        http.post(format!("{base}/v1/watch-page")).json(&json!({
            "db":"db", "module":"clock_calls", "name":name, "credentials":credentials, "args":{},
            "mode":"numbered", "page_size":25, "page":1
        }))
    };
    let mut observer = open(watch("stable", "observer")).await;
    assert_eq!(
        observer.frame().await.1["value"]["rows"][0]["label"],
        "private"
    );

    let (pinned, reached) = tokio::sync::oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel();
    *ACCESS_GATE.lock().unwrap() = Some(ReadGate {
        pinned,
        release: wait,
    });
    let joining = tokio::spawn(watch("gated", "with-grant").send());
    tokio::time::timeout(Duration::from_secs(8), reached)
        .await
        .unwrap()
        .unwrap();
    mutate("revoked")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(
        observer.frame().await.1["value"]["rows"][0]["label"],
        "revoked"
    );
    release.send(()).unwrap();
    let open = joining.await.unwrap().unwrap();
    assert_eq!(open.status(), 503);
    let refusal: Json = open.json().await.unwrap();
    assert_eq!(refusal["code"], "page_resync");
    assert_eq!(refusal["problem"]["retryable"], true);
    assert!(refusal.get("rows").is_none());
    let fresh = watch("gated", "with-grant").send().await.unwrap();
    assert_eq!(fresh.status(), 403);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_local_reauthorization_survives_a_paginated_neighbors_lost_fence() {
    let cluster =
        Cluster::start_with_reauthorization(Arc::new(Factory), 3, Some(Duration::from_millis(60)))
            .await;
    let leader = cluster.leader().await;
    let follower = cluster.follower().await;
    let serving = &cluster.nodes[leader];
    serving.establish_incarnation().await.unwrap();
    let manifest = NativeRuntime::new(&APP).manifest().unwrap();
    serving
        .deploy(b"db", "app", [72; 32], b"", &manifest)
        .await
        .unwrap();
    let http = reqwest::Client::new();
    let base = &cluster.bases[follower];
    let mut page = open(watch(&http, base, 1)).await;
    assert_eq!(page.frame().await.0, "snapshot");
    let mut ordinary = open(http.post(format!("{base}/v1/watch")).json(&json!({
        "db":"db", "module":"app", "name":"ordinary", "args":{}
    })))
    .await;
    assert_eq!(ordinary.frame().await.1["value"], json!([]));
    let cut = cluster.nodes[follower].id();
    for peer in cluster.nodes.iter().map(|n| n.id()).filter(|id| *id != cut) {
        cluster.registry.block(cut, peer);
        cluster.registry.block(peer, cut);
    }
    let (kind, refusal) = page.frame().await;
    assert_eq!(kind, "error", "{refusal}");
    assert_eq!(refusal["problem"]["status"], 503);
    cluster.registry.heal();
    let leader = cluster.leader().await;
    let revision = write(&http, &cluster.bases[leader], "a", 0, "still connected").await;
    let (kind, update) = ordinary.frame().await;
    assert_eq!(kind, "snapshot", "{update}");
    assert_eq!(update["revision"], revision);
    assert_eq!(update["value"][0]["label"], "still connected");
}
