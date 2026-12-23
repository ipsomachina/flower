//! Replay projections against a model built solely from committed mutation arguments.
use super::*;
use flower_client::transport::{ByteStream, StreamResponse};
use futures_util::{StreamExt, future::join_all};
use sha2::{Digest, Sha256};

const PATH: &str = "/v1/projection";

fn request(driver: &str, cursor: &Value) -> Value {
    json!({"db":DB,"module":MODULE,"name":"route","args":{"driver":driver},
           "credentials":driver.to_lowercase(),"version":1,"projection_version":1,
           "limit":2,"cursor":cursor})
}

struct Member {
    http: HttpTransport,
    admin: Credentials,
}

impl Member {
    fn new(cluster: &Cluster, index: usize) -> Self {
        let mut options = TransportOptions::direct();
        options.watch_windows.stream = 1024;
        let url = cluster.members()[index].url.clone();
        Self {
            http: HttpTransport::with_options(url, options).unwrap(),
            admin: Credentials::token(cluster.admin_token()),
        }
    }

    async fn post(
        &self,
        path: &str,
        body: Value,
        auth: Option<&Credentials>,
        status: u16,
    ) -> Value {
        let reply = tokio::time::timeout(
            Duration::from_secs(15),
            self.http
                .post(path, &serde_json::to_vec(&body).unwrap(), auth),
        )
        .await
        .unwrap()
        .unwrap();
        let value: Value = serde_json::from_slice(&reply.body).unwrap();
        assert_eq!(reply.status, status, "{path}: {value}");
        value
    }

    async fn page(&self, driver: &str, cursor: &Value) -> Value {
        self.post(PATH, request(driver, cursor), None, 200).await
    }

    async fn bootstrap_alice(&self) -> Value {
        let first = self.page("Alice", &Value::Null).await;
        assert_eq!(first["kind"], "bootstrap");
        assert_eq!(first["complete"], false);
        let mut last = self.page("Alice", &first["cursor"]).await;
        assert_eq!(last["complete"], true);
        last["cursor"].take()
    }

    async fn live(&self, cursor: &Value) -> StreamResponse {
        let mut body = request("Alice", cursor);
        body["live"] = json!(true);
        tokio::time::timeout(
            Duration::from_secs(10),
            self.http
                .post_stream(PATH, &serde_json::to_vec(&body).unwrap(), None),
        )
        .await
        .unwrap()
        .unwrap()
    }

    async fn write(&self, name: &str, args: &Value) -> u64 {
        let body = json!({"db":DB,"module":MODULE,"name":name,"args":args,
                          "principal":{"subject":"dispatcher"}});
        let reply = self.post("/v1/mutate", body, Some(&self.admin), 200).await;
        reply["revision"].as_u64().unwrap()
    }

    async fn grant(&self, token: &str, driver: Option<&str>) {
        let digest = flower_engine::hex::encode(&Sha256::digest(token));
        self.write("grant", &json!({ "digest":digest, "driver":driver }))
            .await;
    }

    async fn commit(&self, args: Value) -> (u64, Value) {
        let op = if args.get("driver").is_some() {
            "put"
        } else {
            "remove"
        };
        (self.write(op, &args).await, args)
    }
}

fn parcel(key: &str, driver: &str, label: &str, note: Option<&str>, public: bool) -> Value {
    json!({"parcel":key,"driver":driver,"label":label,"note":note,"public_note":public})
}

type Rows = BTreeMap<String, Value>;

/// Use the server's serialization order, even when concurrent writers finish out of order.
fn expected(log: &[(u64, Value)], driver: &str, revision: u64) -> Rows {
    let mut rows = Rows::new();
    for (_, args) in log.iter().filter(|(rev, _)| *rev <= revision) {
        let key = args["parcel"].as_str().unwrap();
        if args["driver"] == driver {
            let mut row = json!({"label":args["label"]});
            if args["public_note"] == true {
                row["note"] = args["note"].clone();
            }
            rows.insert(key.to_owned(), row);
        } else {
            rows.remove(key);
        }
    }
    rows
}

#[derive(Clone, Default)]
struct View {
    cursor: Value,
    rows: Rows,
    revision: u64,
}

impl View {
    fn apply(&mut self, frame: &Value, limit: usize) -> bool {
        assert_eq!(frame["version"], 1);
        assert!(frame["cursor"].is_string(), "{frame}");
        assert_eq!(frame["base"], self.cursor);
        assert!(!frame.to_string().contains("classified"), "{frame}");
        self.cursor = frame["cursor"].clone();
        let complete = frame["complete"].as_bool().unwrap();
        if complete {
            self.revision = frame["revision"].as_str().unwrap().parse().unwrap();
        }
        if let Some(keys) = frame["keys"].as_array() {
            assert_eq!(frame["kind"], "bootstrap");
            assert!(keys.len() <= limit && frame["shared"].is_object());
            assert!(frame.get("changes").is_none());
            for key in keys {
                self.rows
                    .insert(key.as_str().unwrap().into(), frame["shared"].clone());
            }
            return complete;
        }
        let changes = frame["changes"].as_array().unwrap();
        assert!(changes.len() <= limit, "{frame}");
        for change in changes {
            let key = change[0].as_str().unwrap();
            if change[1].is_null() {
                self.rows.remove(key);
            } else {
                self.rows.insert(key.into(), change[1].clone());
            }
        }
        complete
    }

    // Work on a private copy until the final page. Simulate a duplicate
    // delivery by restarting from the last published cursor.
    async fn catch_up(&self, node: &Member, driver: &str, log: &[(u64, Value)]) -> Self {
        let mut staged = self.clone();
        for _ in 0..32 {
            let frame = node.page(driver, &staged.cursor).await;
            if self.revision != 0 {
                assert_eq!(frame["kind"], "delta", "{frame}");
            }
            if staged.apply(&frame, 2) {
                assert_eq!(staged.revision, log.last().unwrap().0);
                assert_eq!(staged.rows, expected(log, driver, staged.revision));
                return staged;
            }
        }
        panic!("no completion for {driver}");
    }
}

fn routes() -> &'static (Vec<u8>, Value) {
    static BUILT: OnceLock<(Vec<u8>, Value)> = OnceLock::new();
    BUILT.get_or_init(|| {
        let guest = wasm("offline-projections");
        let manifest = artifacts::manifest(&guest).unwrap();
        (guest, manifest)
    })
}

const NOTE_READ: &str = "/collections/1/access/fields/note/read";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deployment_rejects_unprovable_slices() {
    use flower_engine::{descriptors::load_module, json::parse_value};
    let manifest = &routes().1;
    assert_eq!(manifest["collections"][1]["name"], "parcels");
    let reject = |bad: &Value| {
        let parsed = parse_value(bad.to_string().as_bytes()).unwrap();
        let err = load_module(&parsed).unwrap_err();
        assert!(err.to_string().contains("projection"), "{err}");
    };
    for (path, replacement) in [
        ("/collections/1/key", json!({"type":"number"})),
        ("/projections/0/index", json!("unknown")),
        (
            "/collections/1/indexes",
            json!([{"name":"by_driver","fields":["driver"]},
                   {"name":"by_driver","fields":["driver","label"]}]),
        ),
        ("/projections/0/fields", json!(["unknown"])),
        (
            "/collections/1/access/read",
            json!({"exists":{"ref":["now"]}}),
        ),
        (
            "/collections/1/access/read",
            json!({"not":{"exists":{"ref":["row","public_note"]}}}),
        ),
        (
            "/collections/1/access/fields",
            json!({"driver":{"read":{"exists":{"ref":["key"]}}}}),
        ),
        (NOTE_READ, json!({"stored":["accounts",{"ref":["key"]}]})),
    ] {
        let mut bad = manifest.clone();
        *bad.pointer_mut(path).unwrap() = replacement;
        reject(&bad);
    }

    // Schema validation uses the first matching field, so a later string
    // declaration must never vouch for a different wire type.
    let mut bad = manifest.clone();
    let row = bad["collections"][1]["value"]["fields"]
        .as_array_mut()
        .unwrap();
    row.insert(
        0,
        json!({"name":"driver","schema":{"type":"number"},"optional":false}),
    );
    reject(&bad);
    let mut bad = manifest.clone();
    bad["collections"][1]["indexes"][0]["fields"] = json!(["driver", "driver"]);
    let route = bad["definitions"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|d| d["name"] == "route")
        .unwrap();
    let args = route["args"]["fields"].as_array_mut().unwrap();
    args.push(args[0].clone());
    reject(&bad);

    // Rename the query, alias and projection together. The SDK would check
    // session permissions instead of the route's declared access.
    let _turn = TURN.lock().await;
    let cluster = launch("projection-names", None, true).await;
    let node = routed(&cluster, agreed_leader(&cluster, &ALL, None).await);
    for name in ["$flower.session.route", "$flower.authorize"] {
        let renamed = manifest
            .to_string()
            .replace("\"route\"", &format!("\"{name}\""));
        let bad = serde_json::from_str(&renamed).unwrap();
        let err = node
            .deploy(DB, MODULE, None, &routes().0, &bad, &deploy_options())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("reserved projection"), "{err}");
    }
    cluster.shutdown().await;
}

async fn start_routes(manifest: &Value) -> (Cluster, usize, Member) {
    let cluster = launch("projections", None, true).await;
    let leader = agreed_leader(&cluster, &ALL, None).await;
    deploy_wasm(&cluster, DB, &routes().0, manifest).await;
    let node = Member::new(&cluster, leader);
    node.grant("alice", Some("Alice")).await;
    node.grant("renewed", Some("Alice")).await;
    node.grant("karim", Some("Karim")).await;
    (cluster, leader, node)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replay_after_reassignment_and_leader_loss() {
    let _turn = TURN.lock().await;
    let (cluster, leader, node) = start_routes(&routes().1).await;
    let mut log = join_all(
        ["a", "b", "c", "d", "e", "00", "é", "🚚", "\\", "\"\n"]
            .map(|key| node.commit(parcel(key, "Alice", key, None, true))),
    )
    .await;
    log.sort_by_key(|(revision, _)| *revision);

    let mut alice = View::default();
    let mut karim = View::default().catch_up(&node, "Karim", &log).await;
    let first = node.page("Alice", &alice.cursor).await;
    assert_eq!(first["kind"], "bootstrap");
    // The string "00" follows single-byte keys in Flower's length-first index.
    assert!(!alice.apply(&first, 2));
    assert_eq!(first["changes"][0][0], "a");
    assert_eq!(first["changes"][1][0], "b");

    // Mutate both sides of the page boundary, including an insertion behind it.
    for change in [
        parcel("a", "Karim", "reassigned", Some("private"), true),
        json!({"parcel":"b"}),
        parcel("0", "Alice", "inserted", Some("visible"), true),
        parcel("e", "Alice", "edited", Some("classified"), false),
    ] {
        log.push(node.commit(change).await);
    }
    alice = alice.catch_up(&node, "Alice", &log).await;
    let follower = Member::new(&cluster, (leader + 1) % 3);
    karim = karim.catch_up(&follower, "Karim", &log).await;

    // Lose a partially applied batch and its serving leader. The previous
    // cursor must still work on the successor, including field removals.
    for change in [
        parcel("0", "Alice", "inserted", Some("classified"), false),
        parcel("c", "Karim", "moved", None, true),
        parcel("e", "Alice", "edited", Some("unmasked"), true),
        json!({"parcel":"d"}),
    ] {
        log.push(node.commit(change).await);
    }
    let partial = node.page("Alice", &alice.cursor).await;
    assert_eq!(partial["history"], first["history"]);
    assert!(partial["history"]["group"].is_string());
    assert_ne!(partial["history"]["incarnation"].as_str().unwrap(), "0");
    assert_eq!(partial["kind"], "delta");
    let mut interrupted = alice.clone();
    assert!(!interrupted.apply(&partial, 2));
    cluster.kill(leader).await.unwrap();
    let survivors: Vec<_> = ALL.into_iter().filter(|&i| i != leader).collect();
    let next = agreed_leader(&cluster, &survivors, Some(leader)).await;
    let node = Member::new(&cluster, next);
    let resumed = interrupted.catch_up(&node, "Alice", &log).await;
    assert_eq!(
        node.page("Alice", &resumed.cursor).await["history"],
        first["history"]
    );
    assert_eq!(
        resumed.rows,
        alice.catch_up(&node, "Alice", &log).await.rows
    );
    alice = resumed;
    karim = karim.catch_up(&node, "Karim", &log).await;
    assert_eq!(
        node.page("Alice", &alice.cursor).await["changes"],
        json!([])
    );

    let survivor = client(&cluster, next);
    let after_loss = survivor.raft_metrics(&admin_options()).await.unwrap()["last_log_index"]
        .as_u64()
        .unwrap();
    // Concurrent, competing writes to the same parcels. The oracle follows
    // committed revisions, independently of request or completion order.
    for round in 0..8 {
        let writes = (0..12).map(|i| {
            let key = format!("p{}", (i * 3 + round) % 7);
            node.commit(if (i + round) % 5 == 0 {
                json!({"parcel":key})
            } else {
                let driver = if i % 2 == 0 { "Alice" } else { "Karim" };
                parcel(
                    &key,
                    driver,
                    &format!("{round}-{i}"),
                    Some("note"),
                    round % 2 == 0,
                )
            })
        });
        let mut racing = request("Alice", &alice.cursor);
        racing["limit"] = json!(32);
        let (committed, page) = tokio::join!(join_all(writes), node.post(PATH, racing, None, 200));
        log.extend(committed);
        log.sort_by_key(|(revision, _)| *revision);
        let mut mid = alice.clone();
        assert!(mid.apply(&page, 32));
        assert_eq!(mid.rows, expected(&log, "Alice", mid.revision));
        (alice, karim) = tokio::join!(
            alice.catch_up(&node, "Alice", &log),
            karim.catch_up(&node, "Karim", &log)
        );
    }

    // The failed leader cannot recover from the log alone. Resume its
    // interrupted batch through the installed snapshot's journal.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let raft = survivor.raft_metrics(&admin_options()).await.unwrap();
            if raft["purged"]["index"]
                .as_u64()
                .is_some_and(|i| i > after_loss)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("purge beyond the stopped member");
    cluster.restart(leader).unwrap();
    agreed_leader(&cluster, &ALL, None).await;
    interrupted
        .catch_up(&Member::new(&cluster, leader), "Alice", &log)
        .await;
    log.push(node.commit(parcel("0", "Karim", "last", None, true)).await);
    for member in ALL {
        cluster.kill(member).await.unwrap();
    }
    for member in ALL {
        cluster.restart(member).unwrap();
    }
    let node = Member::new(&cluster, agreed_leader(&cluster, &ALL, None).await);
    alice = alice.catch_up(&node, "Alice", &log).await;
    karim.catch_up(&node, "Karim", &log).await;

    // The new owner's record exceeds the read limit. Alice still needs
    // the tombstone and must never fetch that record during replay.
    log.push(
        node.commit(parcel("e", "Karim", &"x".repeat(65 << 10), None, true))
            .await,
    );
    alice.catch_up(&node, "Alice", &log).await;
    cluster.shutdown().await;
}

/// Each next write waits for the preceding event to reach the client.
async fn event(stream: &mut ByteStream, name: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut bytes = Vec::new();
        loop {
            bytes.extend(stream.next().await.unwrap().unwrap());
            if bytes.ends_with(b"\n\n") {
                let text = std::str::from_utf8(&bytes).unwrap();
                if let Some(data) = text.lines().find_map(|line| line.strip_prefix("data:")) {
                    assert!(text.contains(&format!("event: {name}\n")), "{text}");
                    return serde_json::from_str(data).unwrap();
                }
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pages_reauthorize_and_slow_clients_cannot_pin_history() {
    let _turn = TURN.lock().await;
    let mut manifest = routes().1.clone();
    let access = &mut manifest["collections"][1]["access"];
    let unless = |flag: &str| json!({"not":{"exists":{"ref":["principal","claims",flag]}}});
    access["read"] = json!({"all":[access["read"].take(), unless("deny_row")]});
    access["fields"]["driver"] = json!({"read":unless("deny_index")});
    let read = &mut access["fields"]["note"]["read"];
    *read = json!({"all":[read.take(), {"exists":{"ref":["key"]}}, unless("withhold")]});
    let (cluster, leader, node) = start_routes(&manifest).await;
    let info = client(&cluster, leader)
        .protocol(&admin_options())
        .await
        .unwrap();
    info.require(&["projection_v1"]).unwrap();
    let mut invalid = request("Alice", &Value::Null);
    invalid["version"] = json!(2);
    node.post(PATH, invalid, None, 400).await;
    let mut invalid = node.live(&json!("x".repeat(8193))).await;
    assert_eq!(
        event(&mut invalid.body, "projection").await["reason"],
        "invalid"
    );

    // Neither side of a move should lose coverage because of a wide row.
    // Exercise both orders of the old and new index buckets.
    let label = "w".repeat(48 << 10);
    node.commit(parcel("wide", "Alice", &label, None, true))
        .await;
    for (from, to) in [("Alice", "Karim"), ("Karim", "Alice")] {
        let old = node.page(from, &Value::Null).await;
        let new = node.page(to, &Value::Null).await;
        node.commit(parcel("wide", to, &label, None, true)).await;
        assert_eq!(
            node.page(from, &old["cursor"]).await["changes"],
            json!([["wide", null]])
        );
        assert_eq!(
            node.page(to, &new["cursor"]).await["changes"],
            old["changes"]
        );
    }
    node.commit(json!({"parcel":"wide"})).await;

    node.write(
        "assign_batch",
        &json!({"parcels":["a","b","c"],"driver":"Alice","label":"personal"}),
    )
    .await;
    let initial = node.page("Alice", &Value::Null).await;
    assert_eq!(initial["complete"], false);
    assert_eq!(initial["keys"], json!(["a", "b"]));
    assert_eq!(initial["shared"]["label"], "personal");
    assert!(initial.get("changes").is_none());
    // The hook accepts these drivers. Bucket denial must be identical for
    // empty and populated routes, including a previously issued cursor.
    for flag in ["deny_row", "deny_index"] {
        for (driver, cursor) in [
            ("Alice", &Value::Null),
            ("Karim", &Value::Null),
            ("Alice", &initial["cursor"]),
        ] {
            let mut denied = request(driver, cursor);
            denied["principal"] = json!({"subject":driver,"claims":{(flag):true}});
            let reply = node.post(PATH, denied, Some(&node.admin), 403).await;
            assert_eq!(reply["code"], "ACCESS_DENIED");
            assert!(reply.get("examined").is_none());
        }
    }
    let interrupted = request("Alice", &initial["cursor"]);
    node.grant("alice", None).await;
    let denied = node.post(PATH, interrupted, None, 403).await;
    assert!(!denied.to_string().contains("personal"));

    node.grant("alice", Some("Alice")).await;
    let cursor = &node.bootstrap_alice().await;
    let mut changed_plan = request("Alice", cursor);
    changed_plan["projection_version"] = json!(2);
    assert_eq!(
        node.post(PATH, changed_plan, None, 200).await["reason"],
        "scope"
    );
    assert_eq!(
        node.page("Karim", cursor).await,
        json!({"version":1,"kind":"reset","reason":"scope"})
    );
    assert_eq!(
        node.page("Alice", &json!("tampered")).await,
        json!({"version":1,"kind":"reset","reason":"invalid"})
    );

    // A trusted gateway can issue fresh expiry claims without changing the
    // route's visibility. A tenant or masking claim change must invalidate it.
    let mut gateway = request("Alice", cursor);
    gateway["principal"] = json!({"subject":"Alice","claims":{"exp":4_000_000_000u64}});
    let accepted = node
        .post(PATH, gateway.clone(), Some(&node.admin), 200)
        .await;
    assert_eq!(accepted["kind"], "delta");
    for principal in [
        json!({"subject":"Alice","tenant":"other"}),
        json!({"subject":"Alice","claims":{"withhold":true}}),
    ] {
        gateway["principal"] = principal;
        let reset = node
            .post(PATH, gateway.clone(), Some(&node.admin), 200)
            .await;
        assert_eq!(reset["reason"], "scope");
    }

    let mut forged = request("Alice", cursor);
    forged["credentials"] = json!("karim");
    forged["principal"] = json!({"subject": "Alice"});
    node.post(PATH, forged, None, 403).await;

    // The device was offline for a transient assignment. Replaying a historical
    // value or even a tombstone could expose a parcel it never saw.
    node.commit(parcel("classified", "Alice", "private", None, true))
        .await;
    node.commit(parcel("classified", "Karim", "private", None, true))
        .await;
    let mut renewed = request("Alice", cursor);
    renewed["credentials"] = json!("renewed");
    let page = node.post(PATH, renewed, None, 200).await;
    assert_eq!(page["kind"], "delta");
    assert_eq!(page["changes"], json!([]));
    let cursor = &page["cursor"];
    let mut stream = node.live(cursor).await;
    assert_eq!(stream.status, 200);
    let ready = event(&mut stream.body, "projection").await;
    assert_eq!(ready["base"], *cursor);
    // A deployment without a journal entry in another database must
    // leave this stream idle. The next event is the local edit.
    deploy_wasm(&cluster, "other", &routes().0, &manifest).await;
    let (revision, _) = node
        .commit(parcel("a", "Alice", "live", Some("classified"), false))
        .await;
    let live = event(&mut stream.body, "projection").await;
    assert_eq!(live["base"], ready["cursor"]);
    assert_eq!(live["changes"], json!([["a", {"label":"live"}]]));
    assert_eq!(live["revision"], revision.to_string());
    assert_eq!(live["examined"], 1);

    // A private note can change without altering Alice's projection.
    // Advance her cursor without disclosing which key was touched.
    node.commit(parcel("a", "Alice", "live", Some("private edit"), false))
        .await;
    let unchanged = node.page("Alice", &live["cursor"]).await;
    assert_eq!(unchanged["kind"], "delta");
    assert_eq!(unchanged["examined"], 1);
    assert_eq!(unchanged["changes"], json!([]));
    assert_ne!(unchanged["cursor"], live["cursor"]);

    // Reach the stream cap and check retry advice. Drop all but the first
    // stream and leave its 1 KiB HTTP/2 window unread throughout expiry.
    let mut idle = Vec::new();
    for _ in 1..128 {
        let subscriber = node.live(&live["cursor"]).await;
        assert_eq!(subscriber.status, 200);
        idle.push(subscriber);
    }
    let busy = node.live(&live["cursor"]).await;
    assert_eq!(busy.status, 503);
    assert!(busy.retry_after_ms.is_some());
    drop(idle);

    for batch in 0..33 {
        join_all(
            (0..8).map(|i| node.commit(parcel("a", "Alice", &format!("v{batch}-{i}"), None, true))),
        )
        .await;
    }
    drop(stream);
    assert_eq!(
        node.page("Alice", cursor).await,
        json!({"version":1,"kind":"reset","reason":"expired"})
    );
    let mut expired = node.live(cursor).await;
    assert_eq!(
        event(&mut expired.body, "projection").await["reason"],
        "expired"
    );
    let cursor = &node.bootstrap_alice().await;

    // Two individually legal before-images exceed one journal slot. Both
    // writes must succeed and replay must fail closed instead of truncating.
    for label in ["x".repeat(34 << 10), "small".into()] {
        let args = json!({"parcels":["a","b"],"driver":"Alice","label":label});
        node.write("assign_batch", &args).await;
    }
    assert_eq!(node.page("Alice", cursor).await["reason"], "expired");
    let checkpoint = node.bootstrap_alice().await;

    // A transaction with more than 64 KiB of changed keys still commits.
    // The slot must be absent instead of silently accepting a partial replay.
    let keys: Vec<_> = (0..80).map(|i| format!("{i:0900}")).collect();
    node.write(
        "assign_batch",
        &json!({"parcels":keys,"driver":"Other","label":"large batch"}),
    )
    .await;
    assert_eq!(node.page("Alice", &checkpoint).await["reason"], "expired");
    let cursor = &node.bootstrap_alice().await;
    let mut stream = node.live(cursor).await;
    assert_eq!(event(&mut stream.body, "projection").await["base"], *cursor);
    node.grant("alice", None).await;
    node.commit(parcel("a", "Alice", "classified", None, true))
        .await;
    assert_eq!(
        event(&mut stream.body, "error").await,
        json!({"version":1,"status":403})
    );
    let denied = node.post(PATH, request("Alice", cursor), None, 403).await;
    assert!(!denied.to_string().contains("classified"));

    // A small tombstone can represent a large source row. Bound live data
    // by bytes independently and repair the suffix across multiple pages.
    let keys: Vec<_> = (0..12).map(|i| format!("p{i:02}")).collect();
    for key in &keys {
        node.commit(parcel(key, "Karim", &"x".repeat(50 << 10), None, true))
            .await;
    }
    let mut probe = request("Karim", &Value::Null);
    probe["limit"] = json!(256);
    let bounded = node.post(PATH, probe, None, 200).await;
    assert_eq!(bounded["complete"], false);
    assert_eq!(bounded["changes"].as_array().unwrap().len(), 10);
    let mut cursor = Value::Null;
    for pair in keys.as_chunks::<2>().0 {
        let page = node.page("Karim", &cursor).await;
        assert_eq!(page["complete"], false);
        assert_eq!(page["changes"][0][0], pair[0]);
        assert_eq!(page["changes"][1][0], pair[1]);
        cursor = page["cursor"].clone();
    }
    let mut body = request("Karim", &cursor);
    body["limit"] = json!(256);
    for key in keys.iter().rev() {
        node.commit(json!({"parcel":key})).await;
    }
    let first = node.post(PATH, body.clone(), None, 200).await;
    assert_eq!(first["complete"], false);
    body["cursor"] = first["cursor"].clone();
    let last = node.post(PATH, body, None, 200).await;
    assert_eq!(last["complete"], true);
    let mut rows = [&first, &last]
        .into_iter()
        .flat_map(|page| page["changes"].as_array().unwrap());
    for key in keys {
        assert_eq!(rows.next().unwrap(), &json!([key, null]));
    }
    assert_eq!(rows.next().unwrap()[0], "classified");
    assert!(rows.next().is_none());

    // Quoting a 1023-byte key exceeds the canonical 1 KiB limit.
    node.commit(parcel(&"p".repeat(1023), "Karim", "large key", None, true))
        .await;
    let refused = node
        .post(PATH, request("Karim", &Value::Null), None, 422)
        .await;
    assert_eq!(refused["code"], "projection_row_limit");

    // A code change reuses the last data revision. Do not wait for the
    // periodic access check to invalidate an unrelated bucket.
    node.grant("alice", Some("Alice")).await;
    let mut stream = node.live(&node.bootstrap_alice().await).await;
    event(&mut stream.body, "projection").await;
    manifest["projections"][0]["version"] = json!(2);
    deploy_wasm(&cluster, DB, &routes().0, &manifest).await;
    assert_eq!(
        event(&mut stream.body, "projection").await["reason"],
        "scope"
    );
    cluster.shutdown().await;
}
