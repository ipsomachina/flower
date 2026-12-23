//! Watches over managed keys on a live node: a key-catalog change moves
//! no database, yet the watches whose results resolved a key refresh,
//! derived values computed from a key drop with the change, and a
//! subscriber whose access decision checked a revoked key loses its
//! stream.

extern crate alloc;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use flower_cluster::network::{InProcessFactory, Registry};
use flower_cluster::node::Node;
use flower_cluster::statemachine::RuntimeFactory;
use flower_crypto::host::CryptoHost;
use flower_crypto::replicated::{ManagedKeys, WrappingKey};
use flower_engine::engine::CallOptions;
use flower_engine::runtime::NativeRuntime;
use flower_sdk::Value;
use flower_server::watch::{Hub, HubMessage};
use tokio::sync::{mpsc, watch};

/// Signing and verifying under a declared catalog key, directly and
/// through derived values, behind a hook that accepts a signature of
/// the caller's name under version 1 as its credential.
mod keys_app {
    use flower_sdk::auth::{Access, AuthRequest, Authentication, Authorization, Principal};
    use flower_sdk::crypto::{
        Algorithm, Crypto, KeyDeclaration, ManagedKeyRef, Usage, hex_decode, hex_encode,
    };
    use flower_sdk::{App, DerivedCtx, QueryCtx, ReadCtx, Value, derived, fail, query};
    use std::sync::atomic::{AtomicBool, Ordering};

    static SESSION_KEYS: [KeyDeclaration; 1] = [KeyDeclaration::new(
        "sessions",
        Algorithm::Ed25519,
        &[Usage::Sign, Usage::Verify],
    )];

    struct Keys;

    impl flower_sdk::app::Component for Keys {
        fn keys(&self) -> &'static [KeyDeclaration] {
            &SESSION_KEYS
        }
    }

    static KEYS: Keys = Keys;

    fn sign_with(
        ctx: &mut flower_sdk::ctx::Ctx<'_, '_>,
        message: &str,
    ) -> flower_sdk::Result<String> {
        let key = SESSION_KEYS[0].key()?;
        let signature =
            Crypto::new(ctx).managed_sign(&key, ManagedKeyRef::Current, message.as_bytes())?;
        Ok(hex_encode(&signature))
    }

    /// `{name, signature}` credentials: `signature` signs `name` under
    /// version 1 of the bound key.
    fn authenticate(
        ctx: &mut QueryCtx<'_, '_>,
        credentials: &Value,
        _request: &AuthRequest,
    ) -> flower_sdk::Result<Option<Principal>> {
        let Value::Object(fields) = credentials else {
            return Ok(None);
        };
        let (Some(Value::String(name)), Some(Value::String(signature))) =
            (fields.get("name"), fields.get("signature"))
        else {
            return Err(fail(
                "UNAUTHENTICATED",
                "credentials need name and signature",
            ));
        };
        let key = SESSION_KEYS[0].key()?;
        let verified = Crypto::new(ctx.ctx()).managed_verify(
            &key,
            ManagedKeyRef::Version(1),
            name.as_bytes(),
            &hex_decode(signature)?,
        )?;
        if !verified {
            return Err(fail("UNAUTHENTICATED", "bad signature"));
        }
        Ok(Some(Principal::new(name.clone(), None, None)?))
    }

    static AUTHORIZATION: Authorization = Authorization {
        authenticate: Authentication::Callback(authenticate),
        default: Access::Public,
        sessions: Access::Public,
        methods: &[],
    };

    /// `message` signed under the binding's active version, in hex.
    #[query]
    pub fn sign(ctx: &mut QueryCtx<'_, '_>, message: String) -> flower_sdk::Result<String> {
        sign_with(ctx.ctx(), &message)
    }

    /// [`sign`], kept as a derived value.
    #[derived]
    pub fn signed(ctx: &mut DerivedCtx<'_, '_>, message: String) -> flower_sdk::Result<String> {
        sign_with(ctx.ctx(), &message)
    }

    /// Read [`signed`].
    #[query]
    pub fn read_signed(ctx: &mut QueryCtx<'_, '_>, message: String) -> flower_sdk::Result<Value> {
        let args = Value::Object([(String::from("message"), Value::String(message))].into());
        ctx.get_derived("app", "signed", &args)
    }

    /// A constant, whoever asks.
    #[query]
    pub fn hello(ctx: &mut QueryCtx<'_, '_>) -> flower_sdk::Result<String> {
        let _ = ctx;
        Ok(String::from("hello"))
    }

    /// Whether [`slow_sign`] stalled yet.
    pub static STALLED: AtomicBool = AtomicBool::new(false);

    /// [`sign`], stalling once after it signed, before it returns.
    #[query]
    pub fn slow_sign(ctx: &mut QueryCtx<'_, '_>, message: String) -> flower_sdk::Result<String> {
        let signature = sign_with(ctx.ctx(), &message)?;
        if !STALLED.swap(true, Ordering::SeqCst) {
            std::thread::sleep(std::time::Duration::from_millis(800));
        }
        Ok(signature)
    }

    #[derive(flower_sdk::FlowerType)]
    pub struct Parcel {
        pub priority: u32,
    }

    #[flower_sdk::collection(name = "parcels", key = String, value = Parcel,
        index(name = "by_priority", fields(priority), ranked))]
    pub struct Parcels;

    static ORDER: flower_sdk::SqlQuery<(), Parcel> = flower_sdk::SqlQuery::new(
        "ordered_parcels",
        "SELECT priority FROM parcels ORDER BY priority, _key LIMIT 100",
        flower_sdk::SqlBudget::new(100, 1_000_000, 1_000_000),
    );

    pub struct PageGate {
        pub reached: tokio::sync::oneshot::Sender<()>,
        pub release: std::sync::mpsc::Receiver<()>,
    }

    pub static PAGE_GATE: std::sync::Mutex<Option<PageGate>> = std::sync::Mutex::new(None);

    #[query(http)]
    fn parcels_page(
        ctx: &mut QueryCtx<'_, '_>,
        keyed: bool,
        refuse: bool,
    ) -> flower_sdk::Result<Vec<Parcel>> {
        let page = ORDER.page(ctx, &())?;
        if keyed {
            Crypto::new(ctx.ctx()).managed_version(&SESSION_KEYS[0].key()?)?;
        }
        let gate = PAGE_GATE.lock().unwrap().take();
        if let Some(gate) = gate {
            let _ = gate.reached.send(());
            gate.release
                .recv_timeout(std::time::Duration::from_secs(8))
                .expect("test released page read");
        }
        if refuse {
            return Err(flower_sdk::Failure::with_details(
                "BUSINESS_REFUSAL",
                "business rule",
                Value::String("application detail".into()),
            ));
        }
        Ok(page)
    }

    static DEFS: [&dyn flower_sdk::Component; 5] =
        [&SIGN, &SIGNED, &READ_SIGNED, &HELLO, &SLOW_SIGN];

    pub static APP: App = App::new(&[
        &KEYS,
        &AUTHORIZATION,
        &DEFS,
        &Parcels,
        &ORDER,
        &PARCELS_PAGE,
    ]);
}

/// Runs the app with crypto over the member's catalog runtime.
struct Factory {
    keys: Arc<ManagedKeys>,
}

impl RuntimeFactory for Factory {
    fn build(
        &self,
        db: &[u8],
        module: &str,
        _wasm: &[u8],
        manifest: &Value,
    ) -> Result<Box<dyn flower_engine::runtime::Runtime>, String> {
        let crypto = CryptoHost::new()
            .with_catalog(self.keys.clone())
            .for_module(db, module, manifest)
            .map_err(|failure| failure.message)?;
        Ok(Box::new(
            NativeRuntime::new(&keys_app::APP).with_crypto(Arc::new(crypto)),
        ))
    }
}

struct Served {
    node: Arc<Node>,
    hub: Arc<Hub>,
    _stop: watch::Sender<bool>,
}

/// An initialized single node with the app deployed, `sessions` bound to
/// a fresh key, and its watch hub pumping.
async fn serve_node() -> (tempfile::TempDir, Served) {
    let dir = tempfile::tempdir().unwrap();
    let registry = Registry::new();
    let keys = Arc::new(ManagedKeys::new(
        Some(WrappingKey::new(&[8; 32])),
        Vec::new(),
    ));
    let node = Node::open(
        1,
        &dir.path().join("n1"),
        Arc::new(openraft::Config::default()),
        InProcessFactory::new(registry.clone()),
        Arc::new(Factory { keys: keys.clone() }),
    )
    .await
    .unwrap()
    .with_key_catalog(keys);
    registry.register(1, node.raft().clone());
    node.initialize(BTreeSet::from([1])).await.unwrap();
    for _ in 0..500 {
        if node.status().leader == Some(1) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let node = Arc::new(node);
    for request in [
        serde_json::json!({"operation":"generate","requestId":"g","name":"signing","algorithm":"Ed25519"}),
        serde_json::json!({"operation":"bind","requestId":"b","name":"sessions","key":"signing","usages":["sign","verify"]}),
    ] {
        node.manage_keys(b"db", request).await.unwrap();
    }
    let manifest = NativeRuntime::new(&keys_app::APP).manifest().unwrap();
    node.deploy(b"db", "app", [9u8; 32], b"", &manifest)
        .await
        .unwrap();
    let hub = Arc::new(Hub::new(node.clone()));
    let (stop, stopped) = watch::channel(false);
    tokio::spawn(hub.clone().run(stopped));
    (
        dir,
        Served {
            node,
            hub,
            _stop: stop,
        },
    )
}

fn message() -> Value {
    Value::Object([("message".to_string(), Value::String("m".to_string()))].into())
}

impl Served {
    async fn watch(
        &self,
        name: &str,
        args: Value,
        credentials: Option<Value>,
    ) -> (serde_json::Value, mpsc::Receiver<HubMessage>) {
        let options = CallOptions {
            credentials,
            ..CallOptions::default()
        };
        let (event, rx) = self
            .hub
            .subscribe_with(b"db", "app", name, &args, &options, false)
            .await
            .unwrap();
        (
            serde_json::from_slice::<serde_json::Value>(&event.value).unwrap(),
            rx,
        )
    }

    async fn keys(&self, request: serde_json::Value) {
        self.node.manage_keys(b"db", request).await.unwrap();
    }

    /// Sign `message` the way the hook's credentials expect.
    async fn sign(&self, message: &str) -> serde_json::Value {
        let args =
            Value::Object([("message".to_string(), Value::String(message.to_string()))].into());
        self.watch("sign", args, None).await.0
    }
}

async fn next(rx: &mut mpsc::Receiver<HubMessage>) -> Option<HubMessage> {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .ok()
        .flatten()
}

fn rotate() -> serde_json::Value {
    serde_json::json!({"operation":"rotate","requestId":"r","name":"signing"})
}

#[tokio::test(flavor = "multi_thread")]
async fn key_changes_refresh_watches_that_resolved_a_key() {
    let (_dir, served) = serve_node().await;
    let (first, mut direct) = served.watch("sign", message(), None).await;
    let (derived, mut through) = served.watch("read_signed", message(), None).await;
    assert_eq!(derived, first);
    served.keys(rotate()).await;
    // No database moved, yet both refresh to the new version's signature:
    // the derived value's outcome dropped with the change.
    for rx in [&mut direct, &mut through] {
        match next(rx).await {
            Some(HubMessage::Snapshot(event)) => {
                assert_ne!(
                    serde_json::from_slice::<serde_json::Value>(&event.value).unwrap(),
                    first
                );
            }
            other => panic!("expected a refreshed signature, got {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn revoking_the_key_a_decision_checked_ends_the_stream() {
    let (_dir, served) = serve_node().await;
    let serde_json::Value::String(signature) = served.sign("ada").await else {
        panic!("a hex signature");
    };
    let credentials = Value::Object(
        [
            ("name".to_string(), Value::String("ada".to_string())),
            ("signature".to_string(), Value::String(signature)),
        ]
        .into(),
    );
    let (hello, mut rx) = served
        .watch(
            "hello",
            Value::Object(Default::default()),
            Some(credentials),
        )
        .await;
    assert_eq!(hello, serde_json::json!("hello"));
    served.keys(rotate()).await;
    served
        .keys(
            serde_json::json!({"operation":"revoke","requestId":"v","name":"signing","version":1}),
        )
        .await;
    match next(&mut rx).await {
        Some(HubMessage::Error { code, .. }) => assert_eq!(code, "unauthorized"),
        other => panic!("expected the stream to end, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_first_evaluation_straddling_a_key_change_catches_up() {
    // The subscription's first evaluation signs under the old version,
    // then stalls while the rotation applies and the hub handles its
    // notice before the entry exists. Installing it must catch up.
    let (_dir, served) = serve_node().await;
    let before = served.sign("m").await;
    let subscribing = {
        let hub = served.hub.clone();
        tokio::spawn(async move {
            hub.subscribe_with(
                b"db",
                "app",
                "slow_sign",
                &message(),
                &CallOptions::default(),
                false,
            )
            .await
            .unwrap()
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    served.keys(rotate()).await;
    let (event, mut rx) = subscribing.await.unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&event.value).unwrap(),
        before,
        "the stalled evaluation signed under the old version"
    );
    match next(&mut rx).await {
        Some(HubMessage::Snapshot(event)) => assert_ne!(
            serde_json::from_slice::<serde_json::Value>(&event.value).unwrap(),
            before
        ),
        other => panic!("expected a catch-up refresh, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pages_require_a_settled_key_publication_across_access_and_the_entire_result() {
    use axum::{body::Body, http::Request};
    use futures_util::StreamExt as _;
    use serde_json::{Value as Json, json};
    use tower::ServiceExt as _;

    let (_dir, served) = serve_node().await;
    assert_ne!(served.node.establish_incarnation().await.unwrap(), 0);
    let mut state = flower_server::api::AppState::new(served.node.clone());
    state.hub = served.hub.clone();
    let router = flower_server::api::router(state);
    let signed = json!({"name":"reader","signature":served.sign("reader").await});
    let request = |watch: bool, mode: &str, credentials: &Json, keyed: bool, refuse: bool| {
        let mut call = json!({"db":"db","module":"app","name":"parcels_page",
            "args":{"keyed":keyed,"refuse":refuse},"credentials":credentials,
            "mode":mode,"page_size":25});
        if mode == "numbered" {
            call["page"] = json!(1);
        }
        let path = if watch { "/v1/watch-page" } else { "/v1/page" };
        Request::post(path)
            .header("content-type", "application/json")
            .body(Body::from(call.to_string()))
            .unwrap()
    };
    let gate = || {
        let (reached, reads) = tokio::sync::oneshot::channel();
        let (release, waits) = std::sync::mpsc::channel();
        *keys_app::PAGE_GATE.lock().unwrap() = Some(keys_app::PageGate {
            reached,
            release: waits,
        });
        (reads, release)
    };
    let report = |response: axum::response::Response| async {
        let bytes = axum::body::to_bytes(response.into_body(), 262_144)
            .await
            .unwrap();
        serde_json::from_slice::<Json>(&bytes).unwrap()
    };
    // A view whose catalog is already publishing cannot certify a managed-key
    // grant. Independent reads retain the same short-transaction semantics.
    let publishing = served.node.engine().lock().await.begin_key_change();
    for (mode, credentials, keyed, status) in [
        ("numbered", &signed, false, 503),
        ("moving", &Json::Null, true, 503),
        ("export", &signed, false, 422),
        ("export", &Json::Null, true, 422),
        ("numbered", &Json::Null, false, 200),
    ] {
        let response = router
            .clone()
            .oneshot(request(false, mode, credentials, keyed, false))
            .await
            .unwrap();
        assert_eq!(response.status(), status);
        let body = report(response).await;
        if status != 200 {
            assert_eq!(body["problem"]["origin"], "host");
            assert!(body.get("rows").is_none());
        }
    }
    drop(publishing);

    // A real rotation can finish after the grant or the guest's key read and
    // before either a model or a business error is handed to HTTP.
    for (n, (credentials, keyed, refuse)) in [
        (&signed, false, false),
        (&signed, false, true),
        (&Json::Null, true, false),
        (&Json::Null, true, true),
    ]
    .into_iter()
    .enumerate()
    {
        let (reads, release) = gate();
        let pending = tokio::spawn(router.clone().oneshot(request(
            false,
            "moving",
            credentials,
            keyed,
            refuse,
        )));
        tokio::time::timeout(Duration::from_secs(6), reads)
            .await
            .unwrap()
            .unwrap();
        served
            .keys(json!({"operation":"rotate","requestId":format!("page-{n}"),"name":"signing"}))
            .await;
        release.send(()).unwrap();
        let response = pending.await.unwrap().unwrap();
        assert_eq!(response.status(), 503);
        let refusal = report(response).await;
        assert_eq!(refusal["code"], "page_resync");
        assert!(refusal.get("details").is_none());
    }
    // A steady presentation still works. While its refresh is evaluating on
    // the old key, a second rotation invalidates this subscriber's grant.
    let opened = router
        .clone()
        .oneshot(request(true, "numbered", &signed, false, false))
        .await
        .unwrap();
    assert_eq!(opened.status(), 200);
    let mut body = opened.into_body().into_data_stream();
    let first = body.next().await.unwrap().unwrap();
    assert!(
        std::str::from_utf8(&first)
            .unwrap()
            .contains("event: snapshot")
    );
    let (reads, release) = gate();
    served
        .keys(json!({"operation":"rotate","requestId":"wake","name":"signing"}))
        .await;
    tokio::time::timeout(Duration::from_secs(6), reads)
        .await
        .unwrap()
        .unwrap();
    served
        .keys(json!({"operation":"rotate","requestId":"during-refresh","name":"signing"}))
        .await;
    release.send(()).unwrap();
    let terminal = tokio::time::timeout(Duration::from_secs(6), body.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = std::str::from_utf8(&terminal).unwrap();
    assert!(
        text.contains("event: error") && text.contains(r#""code":"page_resync""#),
        "{text}"
    );
    assert!(body.next().await.is_none());
}
