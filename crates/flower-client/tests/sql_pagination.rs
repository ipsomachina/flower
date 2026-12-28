use flower_client::{
    RequestOptions,
    pagination::{CursorMode, PageState},
    testing::{MockReply, MockTransport},
    watch::WatchOptions,
};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Debug, PartialEq, Deserialize)]
struct Parcel {
    id: String,
    priority: u32,
    label: String,
}

fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/sql-pagination.json")).unwrap()
}

fn frame(mut response: Value, id: u64) -> String {
    let revision = response
        .as_object_mut()
        .unwrap()
        .remove("revision")
        .unwrap();
    let history = response.as_object_mut().unwrap().remove("history").unwrap();
    format!(
        "event: snapshot\ndata: {}\n\n",
        json!({ "id":id, "value":response, "revision":revision,"history":history })
    )
}

#[tokio::test]
async fn common_moving_priority_fixture_and_safe_refusals() {
    let f = fixture();
    // Parcel d moves from priority 3 to priority 0 before the continuation.
    let mock = MockTransport::scripted([
        MockReply::json(200, &f["open"]),
        MockReply::json(200, &f["after_move"]),
        MockReply::json(410, &f["expired"]["body"]),
        MockReply::json(409, &f["restart"]["body"]),
        MockReply::json(200, &f["empty"]),
    ]);
    let pages = mock
        .client()
        .sql_pages::<Parcel>(
            "dispatch",
            "parcels",
            "route",
            &json!({"driver":"Alice","org":"north"}),
        )
        .unwrap();
    let opts = RequestOptions::default();
    let first = pages
        .after(CursorMode::Moving, 2, None, &opts)
        .await
        .unwrap();
    let ids = |rows: &[Parcel]| rows.iter().map(|r| r.id.clone()).collect::<Vec<_>>();
    assert_eq!(ids(&first.rows), ["a", "b"]);
    let second = pages
        .after(CursorMode::Moving, 2, first.cursor.as_deref(), &opts)
        .await
        .unwrap();
    assert_eq!(ids(&second.rows), ["c"]);
    assert!(second.done);
    assert_eq!(mock.requests()[1].json()["cursor"], f["open"]["cursor"]);
    for code in ["cursor_expired", "cursor_restart"] {
        let err = pages
            .after(CursorMode::Export, 2, first.cursor.as_deref(), &opts)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Some(code));
    }
    let empty = pages.numbered(2, 7, &opts).await.unwrap();
    assert_eq!(
        (
            empty.window.total,
            empty.window.page,
            empty.window.page_count
        ),
        (0, 1, 0)
    );
    assert!(!empty.window.has_previous && !empty.window.has_next);
}

#[tokio::test]
async fn clamped_watch_reopens_at_effective_page_and_discards_previous_lane() {
    let f = fixture();
    let (one, source) = MockReply::event_stream(&frame(f["page2"].clone(), 1));
    let (two, source2) = MockReply::event_stream(&frame(f["after_delete"].clone(), 1));
    let mock = MockTransport::scripted([one, two]);
    let query = mock
        .client()
        .sql_pages::<Parcel>("dispatch", "parcels", "route", &json!({}))
        .unwrap();
    let mut watch = query.watch(2, 9, WatchOptions::default()).unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    let PageState::Live(p) = watch.next().await else {
        panic!("expected first page")
    };
    assert_eq!(p.window.page, 2);
    assert!(!source.open());
    let PageState::Live(p) = watch.next().await else {
        panic!("expected second page")
    };
    assert_eq!(p.window.page, 1);
    let requests = mock.requests();
    assert_eq!(requests[0].path, "/v1/watch-page");
    assert_eq!(requests[0].json()["page"], 9);
    assert_eq!(requests[1].json()["page"], 2);
    assert!(!source2.open());
    watch.cancel();
    assert!(matches!(watch.next().await, PageState::Closed));
}

#[tokio::test]
async fn retired_streams_and_changed_provider_never_deliver_cached_windows() {
    use flower_client::Credentials;
    use std::sync::{Arc, Mutex};

    let f = fixture();
    let (one, source) = MockReply::event_stream(&frame(f["page1"].clone(), 1));
    let (two, source2) = MockReply::event_stream(&frame(f["page2"].clone(), 1));
    let mock = MockTransport::scripted([one, two]);
    let owner = Arc::new(Mutex::new("Alice".to_owned()));
    let provider = owner.clone();
    let query = mock
        .client()
        .sql_pages::<Parcel>("dispatch", "parcels", "route", &json!({}))
        .unwrap();
    let mut watch = query
        .watch(
            2,
            1,
            WatchOptions {
                credentials: Some(Credentials::from_fn(move || {
                    Some(provider.lock().unwrap().clone())
                })),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    assert!(matches!(watch.next().await, PageState::Live(_)));
    let mut future = f["page1"].clone();
    future["revision"] = 900.into();
    assert!(source.push(&frame(future, 2)));
    watch.go_to(2).unwrap();
    assert!(!source.open());
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    let PageState::Live(current) = watch.next().await else {
        panic!("expected page two")
    };
    assert_eq!(current.version.revision, 20);
    assert_eq!(current.window.page, 2);
    *owner.lock().unwrap() = "Karim".into();
    assert!(source2.push(&frame(f["page2"].clone(), 2)));
    assert!(matches!(watch.next().await, PageState::Denied(_)));
    assert!(!source2.open());
    assert!(matches!(watch.next().await, PageState::Closed));
}

#[tokio::test]
async fn missing_patch_base_announces_sync_and_reopens_a_full_window() {
    let f = fixture();
    let (one, lane) = MockReply::event_stream(&frame(f["page1"].clone(), 1));
    let (two, _keep) = MockReply::event_stream(&frame(f["page1"].clone(), 1));
    let mock = MockTransport::scripted([one, two]);
    let query = mock
        .client()
        .sql_pages::<Parcel>("dispatch", "parcels", "route", &json!({}))
        .unwrap();
    let mut watch = query.watch(2, 1, WatchOptions::default()).unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    assert!(matches!(watch.next().await, PageState::Live(_)));
    lane.push("event: patch\ndata: {\"id\":5,\"base\":4,\"revision\":21,\"patch\":[]}\n\n");
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    assert!(!lane.open());
    assert!(matches!(watch.next().await, PageState::Live(_)));
}

#[tokio::test]
async fn dynamic_rows_keep_literal_fields_on_both_page_routes() {
    let mut page = fixture()["page1"].take();
    let rows = json!([
        {"$serde_json::private::RawValue":"null"},
        {"nested":{"$serde_json::private::Number":"2.5"}}
    ]);
    page["rows"] = rows.clone();
    let (reply, _stream) = MockReply::event_stream(&frame(page.clone(), 1));
    let pages = MockTransport::scripted([MockReply::json(200, &page), reply])
        .client()
        .sql_pages::<Value>("db", "m", "f", &())
        .unwrap();
    let first = pages
        .numbered(2, 1, &RequestOptions::default())
        .await
        .unwrap();
    assert_eq!(Value::Array(first.window.rows), rows);
    let mut watch = pages.watch(2, 1, WatchOptions::default()).unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    let PageState::Live(live) = watch.next().await else {
        panic!("missing window")
    };
    assert_eq!(Value::Array(live.window.rows), rows);
}

#[tokio::test]
async fn nested_dynamic_fields_on_generic_rows_cannot_silently_change_type() {
    let mut page = fixture()["page1"].take();
    page["rows"] = json!([{"field":{"$serde_json::private::RawValue":"null"}},{}]);
    let pages = MockTransport::scripted([MockReply::json(200, &page)])
        .client()
        .sql_pages::<std::collections::BTreeMap<String, Value>>("db", "m", "f", &())
        .unwrap();
    assert!(matches!(
        pages.numbered(2, 1, &RequestOptions::default()).await,
        Err(flower_client::FlowerError::Decode(_))
    ));
}

#[tokio::test]
async fn page_rows_preserve_binary64_extremes_while_revision_remains_an_exact_u64() {
    use flower_client::testing::MockBody;
    let numbers = [f64::MAX, f64::from_bits(1), -0.0, 0.1, 9007199254740994.0];
    let encoded = numbers
        .iter()
        .map(f64::to_string)
        .collect::<Vec<_>>()
        .join(",");
    let mut reply = MockReply::json(200, &Value::Null);
    reply.body=MockBody::Full(format!(
        r#"{{"revision":18446744073709551615,"history":{{"group":"g","incarnation":"7"}},"rows":[{encoded}],"done":true,"cursor":null}}"#
    ).into_bytes());
    let pages = MockTransport::scripted([reply])
        .client()
        .sql_pages::<f64>("db", "m", "f", &json!({}))
        .unwrap();
    let page = pages
        .after(CursorMode::Export, 25, None, &RequestOptions::default())
        .await
        .unwrap();
    assert_eq!(page.version.revision, u64::MAX);
    assert_eq!(
        page.rows.iter().map(|n| n.to_bits()).collect::<Vec<_>>(),
        numbers.map(f64::to_bits)
    );
}

#[tokio::test]
async fn a_new_history_can_restart_its_revision_and_cancel_releases_the_waiting_read() {
    let f = fixture();
    let mut reset = f["page1"].clone();
    reset["revision"] = 0.into();
    reset["history"]["incarnation"] = "8".into();
    // TCP can deliver both complete frames in one read. The first snapshot
    // must keep its own incarnation even after the second has been parsed.
    let frames = frame(f["page1"].clone(), 1) + &frame(reset, 2);
    let (one, lane) = MockReply::event_stream(&frames);
    let mock = MockTransport::scripted([one]);
    let query = mock
        .client()
        .sql_pages::<Parcel>("dispatch", "parcels", "route", &json!({}))
        .unwrap();
    let cancel = flower_client::CancellationToken::new();
    let mut watch = query
        .watch(
            2,
            1,
            WatchOptions {
                cancel: Some(cancel.clone()),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    let PageState::Live(first) = watch.next().await else {
        panic!("expected opening history")
    };
    assert_eq!(first.version.history.incarnation.0, 7);
    let PageState::Live(reset) = watch.next().await else {
        panic!("expected fresh history")
    };
    assert_eq!(reset.version.revision, 0);
    assert_eq!(reset.version.history.incarnation.0, 8);
    let cancel_read = async move {
        tokio::task::yield_now().await;
        cancel.cancel()
    };
    let (state, ()) = tokio::join!(watch.next(), cancel_read);
    assert!(matches!(state, PageState::Closed));
    assert!(!lane.open());
}

#[tokio::test]
async fn raw_query_arguments_are_identical_on_unary_and_watch_routes() {
    // Decimal integer literals are validated by the host against the deployed schema.
    let raw = serde_json::value::RawValue::from_string(
        r#"{"exact":9007199254740993.0,"zero":-0}"#.to_owned(),
    )
    .unwrap();
    let args = (&raw, json!({"$serde_json::private::RawValue":"null"}));
    let encoded = serde_json::to_string(&args).unwrap();
    let f = fixture();
    let mock = MockTransport::scripted([
        MockReply::json(200, &f["open"]),
        MockReply::events(&frame(f["page1"].clone(), 1)),
    ]);
    let pages = mock
        .client()
        .sql_pages::<Parcel>("dispatch", "parcels", "route", &args)
        .unwrap();
    pages
        .after(CursorMode::Moving, 2, None, &RequestOptions::default())
        .await
        .unwrap();
    let mut watch = pages.watch(2, 1, WatchOptions::default()).unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    assert!(matches!(watch.next().await, PageState::Live(_)));
    for req in mock.requests() {
        assert!(std::str::from_utf8(&req.body).unwrap().contains(&encoded));
    }
}

#[tokio::test]
async fn refusals_keep_their_status_and_are_fenced_by_the_sending_identity() {
    use flower_client::{Credentials, FlowerError};
    use std::sync::{Arc, Mutex};
    let owner = Arc::new(Mutex::new("Alice".to_owned()));
    let changed = owner.clone();
    let mock = MockTransport::with_handler(move |request| {
        assert_eq!(request.authorization.as_deref(), Some("Bearer Alice"));
        *changed.lock().unwrap() = "Karim".into();
        MockReply::error(403, "custom_refusal", "Alice-only diagnostic")
    });
    let pages = mock
        .client()
        .sql_pages::<Value>("d", "m", "f", &())
        .unwrap();
    mock.push(MockReply::error(422, "page_budget", "work budget exceeded"));
    let opts = RequestOptions::default().credentials(Credentials::from_fn(move || {
        Some(owner.lock().unwrap().clone())
    }));
    let budget = pages.numbered(2, 1, &opts).await.unwrap_err();
    assert_eq!(budget.code(), Some("page_budget"));
    assert_eq!(budget.problem().unwrap().status, 422);
    let refused = pages.numbered(2, 1, &opts).await.unwrap_err();
    assert!(matches!(refused, FlowerError::Auth(_)));
    assert!(!refused.to_string().contains("Alice"));
}

#[tokio::test]
async fn strict_page_fields_reject_ambiguous_metadata_and_unusable_continuations() {
    use flower_client::{FlowerError, testing::MockBody};
    let encoded = fixture()["open"].to_string();
    let cursor = "sealed-after-1-b";
    let inputs = [
        encoded.replace("\"done\":false", "\"done\":true,\"done\":false"),
        encoded.replace("\"revision\":20", "\"revision\":1,\"revision\":20"),
        encoded.replace("\"group\":", "\"group\":\"other\",\"group\":"),
        encoded
            .replace(&format!("\"cursor\":\"{cursor}\","), "")
            .replace("\"done\":false", "\"done\":true"),
        encoded.replace(cursor, &"é".repeat(8193)),
        encoded.replace("\"rows\":", "\"ok\":false,\"rows\":"),
        encoded.clone(),
    ];
    let count = inputs.len();
    let mock = MockTransport::scripted(inputs.map(|raw| {
        let mut reply = MockReply::json(200, &Value::Null);
        reply.body = MockBody::Full(raw.into_bytes());
        reply
    }));
    let pages = mock
        .client()
        .sql_pages::<Value>("d", "m", "f", &())
        .unwrap();
    for index in 0..count {
        let previous = (index + 1 == count).then_some(cursor);
        let result = pages
            .after(CursorMode::Export, 2, previous, &RequestOptions::default())
            .await;
        assert!(
            matches!(result, Err(FlowerError::Decode(_))),
            "case {index}: {result:?}"
        );
    }
}

#[tokio::test]
async fn pre_cancelled_page_watch_closes_before_connecting() {
    let mock = MockTransport::scripted([]);
    let pages = mock
        .client()
        .sql_pages::<Value>("d", "m", "f", &())
        .unwrap();
    let cancel = flower_client::CancellationToken::new();
    cancel.cancel();
    let mut watch = pages
        .watch(
            2,
            1,
            WatchOptions {
                cancel: Some(cancel),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(watch.next().await, PageState::Closed));
    assert!(mock.requests().is_empty());
}

#[tokio::test(start_paused = true)]
async fn export_restarts_only_on_host_invalidation_and_checks_cancel_at_publish() {
    use flower_client::{
        CancellationToken, FlowerError,
        pagination::{CursorPage, ExportSink},
    };
    #[derive(Default)]
    struct Sink {
        begins: u32,
        discards: u32,
        published: bool,
        cancel_at_append: Option<CancellationToken>,
    }
    impl ExportSink<Value> for Sink {
        type Error = FlowerError;
        fn begin(&mut self) -> Result<Option<String>, FlowerError> {
            self.begins += 1;
            Ok(None)
        }
        fn append(&mut self, _: &CursorPage<Value>) -> Result<(), FlowerError> {
            if let Some(token) = &self.cancel_at_append {
                token.cancel();
            }
            Ok(())
        }
        fn publish(&mut self) -> Result<(), FlowerError> {
            self.published = true;
            Ok(())
        }
        fn discard(&mut self) -> Result<(), FlowerError> {
            self.discards += 1;
            Ok(())
        }
    }
    let f = fixture();
    let mock = MockTransport::scripted([
        MockReply::error(422, "cursor_restart", "guest refusal"),
        MockReply::json(409, &f["restart"]["body"]),
        MockReply::json(200, &f["after_move"]),
        MockReply::json(200, &f["after_move"]),
    ]);
    let pages = mock
        .client()
        .sql_pages::<Value>("d", "m", "f", &())
        .unwrap();
    let cancel = CancellationToken::new();
    let mut sink = Sink::default();
    let refused = pages.export(2, 2, &cancel, &mut sink).await.unwrap_err();
    assert_eq!(refused.problem().unwrap().status, 422);
    assert_eq!((sink.begins, sink.discards, sink.published), (1, 1, false));
    let mut sink = Sink::default();
    pages.export(2, 2, &cancel, &mut sink).await.unwrap();
    assert_eq!((sink.begins, sink.discards, sink.published), (2, 1, true));
    let mut sink = Sink {
        cancel_at_append: Some(cancel.clone()),
        ..Sink::default()
    };
    assert!(matches!(
        pages.export(2, 2, &cancel, &mut sink).await,
        Err(FlowerError::Cancelled)
    ));
    assert!(!sink.published);
}

#[tokio::test]
async fn page_watch_observes_changed_credentials_on_a_heartbeat_without_rows() {
    use flower_client::Credentials;
    use std::sync::{Arc, Mutex};
    let owner = Arc::new(Mutex::new("Alice".to_owned()));
    let provider = owner.clone();
    let (stream, lane) = MockReply::event_stream(&frame(fixture()["page1"].clone(), 1));
    let pages = MockTransport::scripted([stream])
        .client()
        .sql_pages::<Parcel>("d", "m", "f", &())
        .unwrap();
    let mut watch = pages
        .watch(
            2,
            1,
            WatchOptions {
                credentials: Some(Credentials::from_fn(move || {
                    Some(provider.lock().unwrap().clone())
                })),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    assert!(matches!(watch.next().await, PageState::Live(_)));
    let change = async {
        tokio::task::yield_now().await;
        *owner.lock().unwrap() = "Karim".into();
        assert!(lane.push(": heartbeat\n\n"));
    };
    let (state, ()) = tokio::join!(watch.next(), change);
    assert!(matches!(state, PageState::Denied(_)));
    assert!(!lane.open());
}

#[tokio::test]
async fn incomplete_http_refusal_still_ends_the_page_read_as_denied() {
    use flower_client::{FlowerClient, Protocol, TransportOptions};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let peer = tokio::spawn(async move {
        let (mut socket, _) = server.accept().await.unwrap();
        let mut bytes = [0; 4096];
        assert!(socket.read(&mut bytes).await.unwrap() > 0);
        socket
            .write_all(
                b"HTTP/1.1 403 Forbidden\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{",
            )
            .await
            .unwrap();
        socket.shutdown().await.unwrap();
    });
    let client = FlowerClient::builder(endpoint)
        .transport_options(TransportOptions {
            protocol: Protocol::Http1,
            ..Default::default()
        })
        .build()
        .unwrap();
    let pages = client.sql_pages::<Value>("d", "m", "f", &()).unwrap();
    let error = pages
        .numbered(2, 1, &RequestOptions::default())
        .await
        .unwrap_err();
    assert!(error.is_auth(), "{error}");
    assert!(!error.is_transient());
    peer.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn credential_rotation_stops_the_next_transport_attempt_in_unary_reads_and_exports() {
    use flower_client::{
        CancellationToken, Credentials, FlowerClient, FlowerError,
        pagination::{CursorPage, ExportSink},
    };
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    #[derive(Default)]
    struct Sink {
        discarded: bool,
    }
    impl ExportSink<Value> for Sink {
        type Error = FlowerError;
        fn begin(&mut self) -> Result<Option<String>, FlowerError> {
            Ok(None)
        }
        fn append(&mut self, _: &CursorPage<Value>) -> Result<(), FlowerError> {
            panic!("a retired request has no rows")
        }
        fn publish(&mut self) -> Result<(), FlowerError> {
            panic!("a retired attempt cannot publish")
        }
        fn discard(&mut self) -> Result<(), FlowerError> {
            self.discarded = true;
            Ok(())
        }
    }
    for export in [false, true] {
        let retired = Arc::new(AtomicBool::new(false));
        let rotate = retired.clone();
        let mock = MockTransport::with_handler(move |request| {
            assert_eq!(request.authorization.as_deref(), Some("Bearer Alice"));
            assert!(
                !rotate.swap(true, Ordering::SeqCst),
                "an old credential was replayed"
            );
            MockReply::error(503, "leader_busy", "retry after handoff")
        });
        let client = FlowerClient::builder("http://mock")
            .transport(mock.clone())
            .credentials(Credentials::from_fn(move || {
                Some(
                    if retired.load(Ordering::SeqCst) {
                        "Karim"
                    } else {
                        "Alice"
                    }
                    .to_owned(),
                )
            }))
            .build()
            .unwrap();
        let pages = client.sql_pages::<Value>("d", "m", "f", &()).unwrap();
        let error = if export {
            let mut sink = Sink::default();
            let error = pages
                .export(2, 2, &CancellationToken::new(), &mut sink)
                .await
                .unwrap_err();
            assert!(sink.discarded);
            error
        } else {
            pages
                .numbered(2, 1, &RequestOptions::retrying())
                .await
                .unwrap_err()
        };
        assert!(error.is_auth(), "{error}");
        assert_eq!(mock.requests().len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_disconnected_watch_rechecks_ownership_after_backoff_and_honors_the_server_wait() {
    use flower_client::Credentials;
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };
    for rotate in [false, true] {
        let owner = Arc::new(Mutex::new("Alice".to_owned()));
        let provider = owner.clone();
        let unavailable =
            json!({"code":"overloaded","message":"retry later","retry_after_ms":3000,"ok":false});
        let mock = MockTransport::scripted([
            MockReply::json(503, &unavailable),
            MockReply::events(&frame(fixture()["page1"].clone(), 1)),
        ]);
        let pages = mock
            .client()
            .sql_pages::<Value>("d", "m", "f", &())
            .unwrap();
        let mut watch = pages
            .watch(
                2,
                1,
                WatchOptions {
                    credentials: Some(Credentials::from_fn(move || {
                        Some(provider.lock().unwrap().clone())
                    })),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(matches!(watch.next().await, PageState::Synchronizing));
        assert!(matches!(watch.next().await, PageState::Offline(_)));
        let start = tokio::time::Instant::now();
        let change = async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if rotate {
                *owner.lock().unwrap() = "Karim".into();
            }
        };
        let (state, ()) = tokio::join!(watch.next(), change);
        assert!(start.elapsed() >= Duration::from_secs(3));
        if rotate {
            assert!(matches!(state, PageState::Denied(_)));
            assert_eq!(mock.requests().len(), 1);
        } else {
            assert!(matches!(state, PageState::Live(_)));
            assert_eq!(mock.requests().len(), 2);
        }
    }
}

#[tokio::test]
async fn publication_preparation_cannot_commit_after_cancellation() {
    use flower_client::{
        CancellationToken, FlowerError,
        pagination::{CursorPage, ExportSink},
    };
    struct Sink(CancellationToken);
    impl ExportSink<Value> for Sink {
        type Error = FlowerError;
        fn begin(&mut self) -> Result<Option<String>, FlowerError> {
            Ok(None)
        }
        fn append(&mut self, _: &CursorPage<Value>) -> Result<(), FlowerError> {
            Ok(())
        }
        fn prepare_publish(&mut self) -> Result<(), FlowerError> {
            self.0.cancel();
            Ok(())
        }
        fn publish(&mut self) -> Result<(), FlowerError> {
            panic!("cancelled during preparation")
        }
        fn discard(&mut self) -> Result<(), FlowerError> {
            Ok(())
        }
    }
    let mock = MockTransport::scripted([MockReply::json(200, &fixture()["after_move"])]);
    let pages = mock
        .client()
        .sql_pages::<Value>("d", "m", "f", &())
        .unwrap();
    let cancel = CancellationToken::new();
    assert!(matches!(
        pages.export(2, 1, &cancel, &mut Sink(cancel.clone())).await,
        Err(FlowerError::Cancelled)
    ));
}

#[tokio::test(start_paused = true)]
async fn explicit_problems_preserve_application_and_authorization_scope() {
    use flower_client::FlowerError;
    use flower_protocol::Origin;
    for (code, status, origin) in [
        ("overloaded", 422, "application"),
        ("queue_purging", 422, "application"),
        ("overloaded", 422, "authorization"),
        ("overloaded", 429, "admission"),
        ("overloaded", 503, "application"),
    ] {
        let problem = json!({"status":status,"origin":origin,"code":code,"message":"refused","execution":"not_started","retryable":false,"details":{"id":"example"}});
        let body = json!({"ok":false,"code":code,"message":"refused","problem":problem});
        let mock = MockTransport::scripted([
            MockReply::json(status, &body),
            MockReply::json(status, &body),
        ]);
        let pages = mock
            .client()
            .sql_pages::<Value>("d", "m", "f", &())
            .unwrap();
        let err = pages
            .numbered(2, 1, &RequestOptions::retrying())
            .await
            .unwrap_err();
        let p = err.problem().unwrap();
        assert_eq!(serde_json::to_value(p).unwrap(), problem);
        assert_eq!(mock.requests().len(), 1);
        let mut watch = pages.watch(2, 1, WatchOptions::default()).unwrap();
        assert!(matches!(watch.next().await, PageState::Synchronizing));
        match (watch.next().await, status, p.origin) {
            (PageState::Denied(err), _, Origin::Authorization) => assert!(err.is_auth()),
            (
                PageState::Failed(FlowerError::Business { details, .. }),
                422,
                Origin::Application,
            ) => assert_eq!(details, p.details),
            (PageState::Failed(err), _, _) => assert_eq!(err.problem().unwrap(), p),
            _ => panic!("a structured refusal must preserve its ownership"),
        }
        assert_eq!(mock.requests().len(), 2);
    }
}

#[tokio::test]
async fn cancellation_inside_row_decoding_retires_unary_and_watch_results() {
    use flower_client::{CancellationToken, FlowerError};
    use serde::Deserializer;
    tokio::task_local! { static CANCEL: CancellationToken; }
    #[derive(Debug)]
    struct Row;
    impl<'de> Deserialize<'de> for Row {
        fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
            Value::deserialize(input)?;
            CANCEL.with(CancellationToken::cancel);
            Ok(Self)
        }
    }
    let page = fixture()["page1"].clone();
    let mock = MockTransport::scripted([
        MockReply::json(200, &page),
        MockReply::events(&frame(page, 1)),
    ]);
    let query = mock.client().sql_pages::<Row>("d", "m", "f", &()).unwrap();
    let first = CancellationToken::new();
    let result = CANCEL
        .scope(first.clone(), async {
            query
                .numbered(2, 1, &RequestOptions::default().cancel(first))
                .await
        })
        .await;
    assert!(matches!(result, Err(FlowerError::Cancelled)));
    let second = CancellationToken::new();
    let mut watch = query
        .watch(
            2,
            1,
            WatchOptions {
                cancel: Some(second.clone()),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    assert!(matches!(
        CANCEL.scope(second, watch.next()).await,
        PageState::Closed
    ));
}

#[tokio::test(start_paused = true)]
async fn interrupted_polls_preserve_connection_timeout_backoff_and_the_last_byte_deadline() {
    use std::{sync::Arc, time::Duration};
    let (fresh, bytes) = MockReply::event_stream(&frame(fixture()["page1"].clone(), 1));
    let mock = MockTransport::scripted([
        MockReply::hang(),
        MockReply::overloaded(Some(450)),
        fresh,
        MockReply::hang(),
    ]);
    let query = mock
        .client()
        .sql_pages::<Value>("d", "m", "f", &())
        .unwrap();
    let owners = Arc::strong_count(&mock);
    let mut watch = query
        .watch(
            2,
            1,
            WatchOptions {
                timeout: Some(Duration::from_millis(330)),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    // The UI can select a periodic event without abandoning its desired page.
    async fn poll_in_slices(
        view: &mut flower_client::pagination::PageWatch<Value>,
        slice: Duration,
        slices: usize,
    ) -> PageState<Value> {
        for _ in 0..slices {
            if let Ok(state) = tokio::time::timeout(slice, view.next()).await {
                return state;
            }
        }
        panic!("the page watch stopped making progress");
    }
    let start = tokio::time::Instant::now();
    let slice = Duration::from_millis(100);
    assert!(
        matches!(poll_in_slices(&mut watch, slice, 4).await, PageState::Offline(err) if err.is_timeout())
    );
    assert!(start.elapsed() >= Duration::from_millis(330));
    assert_eq!(mock.requests().len(), 1);
    assert!(
        matches!(poll_in_slices(&mut watch, slice, 4).await, PageState::Offline(err) if err.code() == Some("overloaded"))
    );
    let refused = tokio::time::Instant::now();
    assert!(matches!(
        poll_in_slices(&mut watch, slice, 6).await,
        PageState::Live(_)
    ));
    assert!(refused.elapsed() >= Duration::from_millis(450));
    assert_eq!(mock.requests().len(), 3);

    let quiet = Duration::from_secs(20);
    assert!(tokio::time::timeout(quiet, watch.next()).await.is_err());
    bytes.push(": heartbeat\n\n");
    assert!(tokio::time::timeout(quiet, watch.next()).await.is_err());
    bytes.push("");
    let silence = tokio::time::Instant::now();
    assert!(
        matches!(poll_in_slices(&mut watch, quiet, 2).await, PageState::Offline(err) if err.is_timeout())
    );
    assert!((Duration::from_secs(24)..Duration::from_secs(26)).contains(&silence.elapsed()));
    assert!(!bytes.open());

    watch.go_to(2).unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    assert!(tokio::time::timeout(slice, watch.next()).await.is_err());
    drop(watch);
    assert_eq!(
        Arc::strong_count(&mock),
        owners,
        "dropping the watch releases its pending transport"
    );
}

#[tokio::test(start_paused = true)]
async fn navigation_retires_pending_headers_and_repeated_gaps_keep_the_fallback() {
    use std::time::Duration;
    let (fresh, stream) = MockReply::event_stream(&frame(fixture()["page2"].clone(), 1));
    let bad_base = "event: patch\ndata: {\"id\":5,\"base\":4,\"revision\":21,\"patch\":[]}\n\n";
    let mock = MockTransport::scripted([
        MockReply::hang(),
        MockReply::events(bad_base),
        MockReply::events(bad_base),
        MockReply::events(bad_base),
        fresh,
    ]);
    let query = mock
        .client()
        .sql_pages::<Value>("d", "m", "f", &())
        .unwrap();
    let mut watch = query.watch(2, 1, WatchOptions::default()).unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    assert!(
        tokio::time::timeout(Duration::from_millis(10), watch.next())
            .await
            .is_err()
    );
    watch.go_to(2).unwrap();
    assert!(matches!(watch.next().await, PageState::Synchronizing));
    for _ in 0..3 {
        assert!(matches!(watch.next().await, PageState::Synchronizing));
    }
    let PageState::Live(current) = watch.next().await else {
        panic!("expected a full page after the gaps")
    };
    assert_eq!(current.window.page, 2);
    let requests: Vec<_> = mock
        .requests()
        .into_iter()
        .map(|request| {
            let json = request.json();
            (
                json["page"].as_u64().unwrap(),
                json["deltas"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        requests,
        [(1, true), (2, true), (2, true), (2, true), (2, false)]
    );
    watch.cancel();
    assert!(!stream.open());
}

#[tokio::test(start_paused = true)]
async fn empty_refusal_chunks_preserve_http_denial_and_allow_timeout_or_cancellation() {
    use flower_client::CancellationToken;
    use std::time::Duration;

    const DIAGNOSTIC: &str = r#"{"ok":false,"code":"custom_denial","message":"scope denied"}"#;
    for (count, cancel, expiry, expected) in [
        (2, false, false, Some("custom_denial")),
        // The shared transport yields on empty chunks. They are neither
        // progress nor EOF, so a timely diagnostic must still arrive.
        (1024, false, false, Some("custom_denial")),
        (8, false, true, Some("status 403")),
        (8, true, false, None),
    ] {
        let (mut reply, body) = MockReply::event_stream("");
        reply.status = 403;
        for _ in 0..count {
            body.push("");
        }
        body.push(DIAGNOSTIC);
        drop(body);
        let mock = MockTransport::scripted([reply]);
        let pages = mock
            .client()
            .sql_pages::<Value>("d", "m", "f", &())
            .unwrap();
        let token = CancellationToken::new();
        let mut view = pages
            .watch(
                2,
                1,
                WatchOptions {
                    timeout: Some(Duration::from_secs(1)),
                    cancel: Some(token.clone()),
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(matches!(view.next().await, PageState::Synchronizing));
        // Poll the response first: the ready stream must yield for the competing action.
        let interrupt = async {
            if cancel {
                token.cancel();
            }
            if expiry {
                tokio::time::advance(Duration::from_secs(2)).await;
            }
        };
        let (state, ()) = tokio::join!(biased; view.next(), interrupt);
        match (state, expected) {
            (PageState::Denied(err), Some(code)) => {
                assert_eq!(err.code(), Some(code));
                assert!(err.is_auth());
            }
            (PageState::Closed, None) => {}
            (other, _) => panic!("unexpected refusal after {count} empty reads: {other:?}"),
        }
    }
}
