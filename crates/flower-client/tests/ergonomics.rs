extern crate alloc;
use flower_client::{
    testing::{MockReply, MockTransport},
    watch::SubscribeOptions,
    *,
};
use flower_sdk::{FlowerType, MutationOp, QueryOp};
use serde_json::json;
use std::{sync::Arc, time::Duration};

#[derive(FlowerType)]
struct Args {
    key: String,
}
const PUT: MutationOp<Args, String> = MutationOp::new("put");
const GET: QueryOp<Args, String> = QueryOp::new("get");
fn identity() -> RetryIdentity {
    RetryIdentity {
        incarnation: 9,
        epoch: 2,
        min_epoch: 1,
        epoch_ms: None,
        initialized: true,
    }
}

#[tokio::test]
async fn persisted_commands_reuse_their_identity_after_a_lost_response() {
    let mock = MockTransport::scripted([MockReply::hang(), MockReply::ok(json!("done"))]);
    let scope = mock.client().database("db").module("app");
    let command = scope
        .prepare_with_identity(&PUT, &Args { key: "a".into() }, &identity())
        .unwrap();
    let encoded = serde_json::to_vec(&command).unwrap();
    let failure = scope
        .execute(
            &command,
            &CommandOptions::new().timeout(Duration::from_millis(5)),
        )
        .await
        .unwrap_err();
    assert_eq!(failure.request_id, command.request_id());
    assert_eq!(failure.execution, Execution::Unknown);
    let restored: PreparedCommand<String> = serde_json::from_slice(&encoded).unwrap();
    let result = scope
        .execute(&restored, &CommandOptions::new())
        .await
        .unwrap();
    assert_eq!(result.value, "done");
    assert_eq!(result.request_id, command.request_id());
    let requests = mock.requests();
    assert_eq!(
        requests[0].json()["idempotency_key"],
        requests[1].json()["idempotency_key"]
    );
    assert!(command.request_id().starts_with("f1:0000000000000009:2:"));
}

#[tokio::test]
async fn cancelled_before_sending_is_distinguished_from_an_unknown_outcome() {
    let mock = MockTransport::scripted([]);
    let scope = mock.client().database("db").module("app");
    let command = scope
        .prepare_with_identity(&PUT, &Args { key: "a".into() }, &identity())
        .unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let error = scope
        .execute(&command, &CommandOptions::new().cancel(cancel))
        .await
        .unwrap_err();
    assert_eq!(error.execution, Execution::NotStarted);
    assert!(mock.requests().is_empty());
}

#[tokio::test(start_paused = true)]
async fn typed_transactions_distinguish_a_preflight_stop_from_an_interrupted_send() {
    let mock = MockTransport::scripted([MockReply::hang()]);
    let tx = TypedTransaction::new()
        .step("db", "app", &PUT, &Args { key: "a".into() })
        .unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();
    for options in [
        CommandOptions::new().cancel(cancel),
        CommandOptions::new().deadline(tokio::time::Instant::now().into_std()),
        CommandOptions::new().timeout(Duration::ZERO),
        CommandOptions::new().retry(RetryPolicy::default().attempt_timeout(Duration::ZERO)),
    ] {
        let error = tx.execute(&mock.client(), &options).await.unwrap_err();
        assert_eq!(error.execution, Execution::NotStarted);
        assert!(mock.requests().is_empty());
    }
    let options = CommandOptions::new().timeout(Duration::from_millis(5));
    let error = tx.execute(&mock.client(), &options).await.unwrap_err();
    assert_eq!(error.execution, Execution::Unknown);
    assert_eq!(mock.requests().len(), 1);
}

#[tokio::test]
async fn borrowed_call_arguments_reach_the_server_without_rounding() {
    use flower_protocol::{
        json,
        request::{MutationRequest, QueryRequest},
    };

    let raw = r#"{"$serde_json::private::Number":"x","key":1.99999999999999999999}"#;
    let args: &serde_json::value::RawValue = serde_json::from_str(raw).unwrap();
    let mock = MockTransport::scripted([MockReply::ok(json!(true)), MockReply::ok(json!(true))]);
    let client = mock.client();
    client
        .query::<_, bool>("db", "app", "get", args, &Default::default())
        .await
        .unwrap();
    let response = client
        .mutate::<_, bool>(
            "db",
            "app",
            "put",
            args,
            &MutationOptions {
                expected_revision: Some(11),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let requests = mock.requests();
    let query: QueryRequest = serde_json::from_slice(&requests[0].body).unwrap();
    let mutation: MutationRequest = serde_json::from_slice(&requests[1].body).unwrap();
    assert_eq!(mutation.idempotency_key, Some(response.request_id));
    assert_eq!(mutation.expected_revision, Some(11));
    assert_eq!(query.args, mutation.call.args);
    assert_eq!(query.args["$serde_json::private::Number"], "x");
    assert_eq!(query.args["key"].as_f64(), Some(2.0));
    for request in requests {
        assert_eq!(json::argument_source(&request.body), Some(raw));
    }
}

#[tokio::test]
async fn calls_and_public_watches_keep_literal_json_keys() {
    use flower_sdk::Value;
    use serde_json::Value as Json;

    let json = json!({"nested": [
        {"$serde_json::private::RawValue": "null"},
        {"$serde_json::private::Number": "123"},
        2.5
    ]});
    let expected = flower_protocol::json::from_json(&json).unwrap();
    let events = format!("event: snapshot\ndata: {{\"revision\":1,\"value\":{json}}}\n\n");
    let mock = MockTransport::scripted([
        MockReply::ok(json.clone()),
        MockReply::ok(json.clone()),
        MockReply::events(&events),
        MockReply::events(&events),
        MockReply::events(&events),
        MockReply::events(&events),
    ]);
    let client = mock.client();
    let query = client
        .query::<_, Json>("db", "app", "get", &json, &Default::default())
        .await
        .unwrap();
    let mutation = client
        .mutate::<_, Json>("db", "app", "put", &json, &Default::default())
        .await
        .unwrap();
    assert_eq!(query.value, json);
    assert_eq!(mutation.value, json);
    for request in mock.requests() {
        assert_eq!(request.json()["args"], json);
    }
    let mut watch = client
        .watch::<Json>("db", "app", "get", &Json::Null, &Default::default())
        .await
        .unwrap();
    assert_eq!(watch.next().await.unwrap().unwrap().value, json);
    let mut sub = client.subscribe::<Json>("db", "app", "get", &Json::Null, &Default::default());
    assert_eq!(sub.next().await.unwrap().unwrap().value, json);
    let mut typed = client
        .typed_watch::<_, Value>("db", "app", "get", &Value::Null, &Default::default())
        .await
        .unwrap();
    assert_eq!(typed.next().await.unwrap().unwrap().value, expected);
    let mut typed_sub = client
        .typed_subscribe::<_, Value>("db", "app", "get", &Value::Null, &Default::default())
        .unwrap();
    assert_eq!(typed_sub.next().await.unwrap().unwrap().value, expected);
}

#[tokio::test]
async fn the_http_envelope_does_not_reduce_the_depth_of_a_guest_result() {
    let value = (0..flower_sdk::value::MAX_VALUE_DEPTH - 1)
        .fold(flower_sdk::Value::Null, |v, _| {
            flower_sdk::Value::Array(vec![v])
        });
    flower_sdk::abi::encode_ok(value.clone())
        .validate()
        .unwrap();
    let json = flower_protocol::json::to_json(&value).unwrap();
    let mock = MockTransport::scripted([MockReply::ok(json.clone()), MockReply::ok(json.clone())]);
    let client = mock.client();
    let query = client
        .query_value("db", "app", "get", &json!(null), &RequestOptions::new())
        .await
        .unwrap();
    assert_eq!(query.value, json);
    let mutation = client
        .mutate_value("db", "app", "put", &json!(null), &MutationOptions::new())
        .await
        .unwrap();
    assert_eq!(mutation.value, json);
}

#[tokio::test]
async fn deeply_nested_refusal_details_keep_the_recorded_receipt() {
    let details = (0..flower_sdk::value::MAX_VALUE_DEPTH)
        .fold(json!(null), |v, _| serde_json::Value::Array(vec![v]));
    let body = json!({
        "ok": false, "code": "declined", "message": "no", "details": details,
        "receipt_recorded": true, "revision": 3, "position": 5,
        "problem": {
            "status": 422, "code": "declined", "message": "no", "details": details,
            "origin": "application", "execution": "decided", "retryable": false
        }
    });
    let mock = MockTransport::scripted([MockReply::json(422, &body)]);
    let error = mock
        .client()
        .mutate_value("db", "app", "put", &json!(null), &MutationOptions::new())
        .await
        .unwrap_err();
    assert!(matches!(error, FlowerError::Business {
        receipt_recorded: true, details: Some(value), ..
    } if value == details));
}

#[tokio::test]
async fn watch_open_preserves_large_declared_errors_across_chunks() {
    let details = "x".repeat(300 << 10);
    let body = json!({
        "ok": false, "code": "declined", "message": "no", "details": details,
        "problem": {
            "status": 422, "code": "declined", "message": "no", "details": details,
            "origin": "application", "execution": "decided", "retryable": false
        }
    })
    .to_string();
    let (mut reply, handle) = MockReply::event_stream(" ");
    reply.status = 422;
    handle.push(&body[..512 << 10]);
    handle.push(&body[512 << 10..]);
    drop(handle);
    let mock = MockTransport::scripted([reply]);
    let mut watch = mock
        .client()
        .typed_subscribe_declared::<_, (), flower_sdk::Failure>(
            "db",
            "app",
            "get",
            &(),
            &SubscribeOptions::default(),
        )
        .unwrap();
    let error = watch.next().await.unwrap().unwrap_err();
    let failure = error.declared().unwrap();
    assert_eq!(failure.code, "declined");
    assert!(
        matches!(&failure.details, Some(flower_sdk::Value::String(value)) if value == &details)
    );
    assert!(watch.next().await.is_none());
}

#[tokio::test]
async fn watch_open_keeps_the_smaller_limit_for_proxy_errors() {
    let text = "x".repeat(512 << 10);
    for (status, page) in [
        (422, format!("<html>{text}</html>")),
        (422, json!({"error": text}).to_string()),
        (
            503,
            json!({"ok": false, "code": "forward", "message": text}).to_string(),
        ),
    ] {
        let mut reply = MockReply::events(&page);
        reply.status = status;
        let client = MockTransport::scripted([reply]).client();
        let error = client
            .watch_deltas(
                "db",
                "app",
                "get",
                &json!({}),
                &watch::WatchOptions::default(),
            )
            .await
            .unwrap_err();
        let problem = error.problem().unwrap();
        assert_eq!(problem.status, status);
        assert_eq!(problem.message, "HTTP error body exceeds 512 KiB");
    }
}

#[tokio::test]
async fn watch_open_preserves_deep_business_failure_details() {
    let details = (0..flower_sdk::value::MAX_VALUE_DEPTH)
        .fold(json!(null), |v, _| serde_json::Value::Array(vec![v]));
    let body = json!({"ok": false, "code": "declined", "message": "no", "details": details});
    let mock = MockTransport::scripted([MockReply::json(422, &body)]);
    let error = mock
        .client()
        .watch_deltas(
            "db",
            "app",
            "get",
            &json!({}),
            &watch::WatchOptions::default(),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, FlowerError::Business {
        details: Some(value), ..
    } if value == details));
}

#[tokio::test(start_paused = true)]
async fn query_failures_named_like_write_refusals_are_terminal_for_watches_and_queries() {
    for code in ["queue_purging", "wrong_history"] {
        let body = json!({
            "ok": false, "code": code, "message": "no", "details": "field",
            "problem": {
                "status": 422, "code": code, "message": "no", "details": "field",
                "origin": "application", "execution": "decided", "retryable": false
            }
        });
        let mock = MockTransport::scripted([
            MockReply::json(422, &body),
            MockReply::json(422, &body),
            MockReply::error(403, "forbidden", "unexpected reconnect"),
        ]);
        let client = mock.client();
        let mut sub = client
            .typed_subscribe_declared::<_, (), flower_sdk::Failure>(
                "db",
                "app",
                "get",
                &(),
                &SubscribeOptions::default(),
            )
            .unwrap();
        let watch_error = sub.next().await.unwrap().unwrap_err();
        assert!(sub.next().await.is_none());
        assert_eq!(mock.requests().len(), 1);
        let query_error = client
            .typed_query_declared::<_, (), flower_sdk::Failure>(
                "db",
                "app",
                "get",
                &(),
                &RequestOptions::default(),
            )
            .await
            .unwrap_err();
        for error in [watch_error, query_error] {
            let failure = error.declared().unwrap();
            assert_eq!(failure.code, code);
            assert!(failure.details.is_some());
            assert!(!error.source().is_transient());
            assert_eq!(error.source().execution(), Execution::Decided);
        }
    }
}

#[tokio::test]
async fn malformed_successes_are_rejected_while_explicit_null_is_valid() {
    let mock = MockTransport::scripted([
        MockReply::json(200, &json!({"ok":true})),
        MockReply::json(200, &json!({"ok":true,"value":null})),
        MockReply::json(200, &json!({"ok":true,"value":null})),
        MockReply::json(200, &json!({"ok":true,"value":null})),
    ]);
    let client = mock.client();
    let options = RequestOptions::new();
    assert!(matches!(
        client
            .query_value("db", "app", "get", &json!({}), &options)
            .await,
        Err(FlowerError::Decode(_))
    ));
    let null = client
        .query_value("db", "app", "get", &json!({}), &options)
        .await
        .unwrap();
    assert!(null.value.is_null());
    assert_eq!(null.staleness, Some(Staleness::Unknown));
    assert!(matches!(
        client
            .mutate_value("db", "app", "put", &json!({}), &MutationOptions::new())
            .await,
        Err(FlowerError::Decode(_))
    ));
    assert!(matches!(
        client
            .deploy("db", "app", None, &[], &json!({}), &options)
            .await,
        Err(FlowerError::Decode(_))
    ));
}

#[tokio::test]
async fn retries_preserve_structured_causes_and_prior_uncertainty() {
    let mock = MockTransport::scripted([
        MockReply::error(502, "upstream", "lost reply"),
        MockReply::overloaded(Some(0)),
    ]);
    let retry = RetryPolicy {
        attempts: 2,
        initial_delay: Duration::ZERO,
        max_delay: Duration::ZERO,
        through_overload: false,
        ..RetryPolicy::default()
    };
    let error = mock
        .client()
        .query_value(
            "db",
            "app",
            "get",
            &json!({}),
            &RequestOptions::new().retry(retry),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        FlowerError::RetryFailed { attempts: 2, .. }
    ));
    assert_eq!(error.problem().unwrap().code, "overloaded");
    assert_eq!(error.execution(), Execution::Unknown);
    let auth = MockTransport::scripted([MockReply::error(403, "ACCESS_DENIED", "tenant mismatch")]);
    let error = auth
        .client()
        .query_value("db", "app", "get", &json!({}), &RequestOptions::new())
        .await
        .unwrap_err();
    assert!(error.is_auth());
    assert_eq!(error.problem().unwrap().message, "tenant mismatch");
}

fn token() -> ReadToken {
    ReadToken {
        version: 1,
        database: "db".into(),
        group: "root".into(),
        incarnation: Incarnation(9),
        revision: Revision(7),
        position: LogPosition(12),
    }
}
#[tokio::test]
async fn unbounded_queries_require_consistent_tokens_for_the_requested_database() {
    let header = flower_protocol::TOKEN_HEADER;
    let encoded = token().encode().unwrap();
    let mut other = token();
    other.database = "other".into();
    let reply = |token: ReadToken| {
        MockReply::json(
            200,
            &json!({"ok":true, "value":"value", "read_token":token}),
        )
    };
    let client = MockTransport::scripted([
        MockReply::ok(json!("value")).with_header(header, &other.encode().unwrap()),
        reply(other),
        MockReply::ok(json!("value"))
            .with_header(header, &encoded)
            .with_header(header, &encoded),
        reply(token()).with_header(header, &encoded),
        reply(token()),
    ])
    .client();
    for _ in 0..3 {
        assert!(matches!(
            client
                .query_value("db", "app", "get", &json!({}), &RequestOptions::new())
                .await,
            Err(FlowerError::Decode(_))
        ));
    }
    for _ in 0..2 {
        let result = client
            .query_value("db", "app", "get", &json!({}), &RequestOptions::new())
            .await
            .unwrap();
        assert_eq!(result.read_token, Some(token()));
    }
}

#[tokio::test]
async fn causal_queries_require_an_acknowledged_token_and_preserve_it() {
    let mut minimum = token();
    minimum.position = LogPosition(19);
    let bound = minimum.encode().unwrap();
    let reply = |observed: &ReadToken| {
        MockReply::ok(json!("value"))
            .with_header(flower_protocol::TOKEN_HEADER, &observed.encode().unwrap())
    };
    let mut behind = minimum.clone();
    behind.position = LogPosition(18);
    let mut moved = minimum.clone();
    moved.group = "west".into();
    moved.incarnation = Incarnation(10);
    moved.position = LogPosition(0);
    let mock = MockTransport::scripted([
        reply(&behind).with_header(flower_protocol::AT_LEAST_HEADER, &bound),
        reply(&minimum),
        reply(&minimum).with_header(flower_protocol::AT_LEAST_HEADER, &behind.encode().unwrap()),
        reply(&minimum)
            .with_header(flower_protocol::AT_LEAST_HEADER, &bound)
            .with_header(flower_protocol::AT_LEAST_HEADER, &behind.encode().unwrap()),
        reply(&minimum)
            .with_header(flower_protocol::TOKEN_HEADER, &behind.encode().unwrap())
            .with_header(flower_protocol::AT_LEAST_HEADER, &bound),
        MockReply::json(
            200,
            &json!({"ok":true,"value":"value","read_token":minimum}),
        )
        .with_header(flower_protocol::AT_LEAST_HEADER, &bound),
        MockReply::json(200, &json!({"ok":true,"value":"value","read_token":behind}))
            .with_header(flower_protocol::TOKEN_HEADER, &bound)
            .with_header(flower_protocol::AT_LEAST_HEADER, &bound),
        reply(&moved).with_header(flower_protocol::AT_LEAST_HEADER, &bound),
        MockReply::ok(json!("value")),
    ]);
    let scope = mock.client().database("db").module("app");
    let args = Args { key: "a".into() };
    for _ in 0..7 {
        assert!(
            scope
                .query(&GET, &args)
                .at_least(minimum.clone())
                .await
                .is_err()
        );
    }
    let read = scope
        .query(&GET, &args)
        .at_least(minimum.clone())
        .await
        .unwrap();
    assert_eq!(read.read_token, Some(moved));
    assert_eq!(
        mock.requests()[0].header(flower_protocol::AT_LEAST_HEADER),
        Some(bound.as_str())
    );
    let error = scope
        .query(&GET, &args)
        .at_least(minimum)
        .await
        .unwrap_err();
    assert!(matches!(error.source(), FlowerError::Unsupported(_)));
}

#[tokio::test]
async fn failed_watch_resync_discards_the_old_stream_and_its_buffered_frames() {
    let (reply, handle) = MockReply::event_stream(concat!(
        "event: snapshot\ndata: {\"revision\":1,\"id\":1,\"value\":1}\n\n",
        "event: patch\ndata: {\"revision\":3,\"id\":3,\"base\":2,\"patch\":[]}\n\n",
        "event: snapshot\ndata: {\"revision\":4,\"id\":4,\"value\":4}\n\n",
    ));
    let mock = MockTransport::scripted([reply, MockReply::error(403, "denied", "revoked")]);
    let mut watch = mock
        .client()
        .watch::<u64>("db", "app", "get", &json!({}), &Default::default())
        .await
        .unwrap();
    assert_eq!(watch.next().await.unwrap().unwrap().value, 1);
    assert!(watch.next().await.unwrap().unwrap_err().is_auth());
    assert!(watch.next().await.is_none());
    assert!(!handle.open());
}

#[tokio::test]
async fn incompatible_watch_resync_ends_the_subscription() {
    let snapshot = "event: snapshot\ndata: {\"revision\":3,\"value\":3}\n\n";
    let mock = MockTransport::scripted([
        MockReply::events(
            "event: patch\ndata: {\"revision\":2,\"id\":2,\"base\":1,\"patch\":[]}\n\n",
        ),
        MockReply::events(snapshot).with_header("x-flower-protocol-version", "2"),
        MockReply::events(snapshot),
    ]);
    let mut subscription = mock.client().subscribe::<u64>(
        "db",
        "app",
        "get",
        &json!({}),
        &SubscribeOptions::default(),
    );
    assert!(matches!(
        subscription.next().await,
        Some(Err(FlowerError::Decode(_)))
    ));
    assert!(subscription.next().await.is_none());
    assert_eq!(mock.requests().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn dropping_a_poll_during_resync_cannot_resume_the_gapped_stream() {
    let (reply, handle) = MockReply::event_stream(concat!(
        "event: snapshot\ndata: {\"revision\":1,\"id\":1,\"value\":1}\n\n",
        "event: patch\ndata: {\"revision\":3,\"id\":3,\"base\":2,\"patch\":[]}\n\n",
        "event: snapshot\ndata: {\"revision\":4,\"id\":4,\"value\":4}\n\n",
    ));
    let mock = MockTransport::scripted([
        reply,
        MockReply::hang(),
        MockReply::events("event: snapshot\ndata: {\"revision\":5,\"value\":5}\n\n"),
    ]);
    let mut subscription = mock.client().subscribe::<u64>(
        "db",
        "app",
        "get",
        &json!({}),
        &SubscribeOptions::default(),
    );
    assert_eq!(subscription.next().await.unwrap().unwrap().value, 1);
    // A competing select! branch wins while the replacement is opening.
    {
        let mut next = std::pin::pin!(subscription.next());
        assert!(futures_util::poll!(&mut next).is_pending());
        assert_eq!(mock.requests().len(), 2);
    }
    assert!(!handle.open());
    let update = subscription.next().await.unwrap().unwrap();
    assert_eq!((update.value, update.reset), (5, true));
}

#[tokio::test(start_paused = true)]
async fn dropped_watch_polls_share_the_same_connection_attempt_and_timeout() {
    for gap in [false, true] {
        let mock = MockTransport::scripted([]);
        if gap {
            mock.push(MockReply::events(
                "event: patch\ndata: {\"revision\":2,\"id\":2,\"base\":1,\"patch\":[]}\n\n",
            ));
        }
        mock.push(MockReply::hang());
        let options = SubscribeOptions {
            watch: watch::WatchOptions {
                timeout: Some(Duration::from_secs(5)),
                ..Default::default()
            },
            max_reconnects: Some(0),
            ..Default::default()
        };
        let mut subscription =
            mock.client()
                .subscribe::<u64>("db", "app", "get", &json!({}), &options);
        let start = tokio::time::Instant::now();
        // A periodic task wins select! while the HTTP headers are pending.
        for _ in 0..4 {
            let mut next = std::pin::pin!(subscription.next());
            assert!(futures_util::poll!(&mut next).is_pending());
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        assert!(subscription.next().await.unwrap().unwrap_err().is_timeout());
        assert_eq!(mock.requests().len(), if gap { 2 } else { 1 });
        assert_eq!(start.elapsed(), Duration::from_secs(5));
        assert!(subscription.next().await.is_none());
    }
}

#[tokio::test]
async fn buffered_watch_frames_keep_the_history_of_their_own_snapshot() {
    let mock = MockTransport::scripted([MockReply::events(concat!(
        "event: snapshot\ndata: {\"revision\":100,\"id\":1,\"history\":{\"group\":\"root\",\"incarnation\":\"9\"},\"value\":1}\n\n",
        "event: patch\ndata: {\"revision\":101,\"id\":2,\"base\":1,\"patch\":[]}\n\n",
        "event: reset\ndata: {\"revision\":2,\"history\":{\"group\":\"root\",\"incarnation\":\"10\"},\"value\":2}\n\n",
        "event: snapshot\ndata: {\"revision\":1,\"history\":null,\"value\":3}\n\n",
    ))]);
    let options = SubscribeOptions {
        monotonic: true,
        max_reconnects: Some(0),
        ..SubscribeOptions::default()
    };
    let mut subscription = mock
        .client()
        .subscribe::<u64>("db", "app", "get", &json!({}), &options);
    for (revision, incarnation, reset) in [
        (100, Some(9), true),
        (101, Some(9), false),
        (2, Some(10), true),
        (1, None, true),
    ] {
        let update = subscription.next().await.unwrap().unwrap();
        assert_eq!((update.revision, update.reset), (revision, reset));
        assert_eq!(update.history.map(|h| h.incarnation.0), incarnation);
        assert_eq!(update.read_token.map(|t| t.incarnation.0), incarnation);
    }
}

#[tokio::test]
async fn oversized_watch_tokens_preserve_history_and_the_last_usable_session_bound() {
    let mock = MockTransport::scripted([MockReply::events(concat!(
        "event: snapshot\ndata: {\"revision\":10,\"id\":1,\"history\":{\"group\":\"root\",\"incarnation\":\"9\"},\"value\":1}\n\n",
        "event: patch\ndata: {\"revision\":100,\"id\":2,\"base\":1,\"patch\":[]}\n\n",
    ))]);
    let mut previous = token();
    previous.database.clear();
    previous.database = "x".repeat(6144 - serde_json::to_vec(&previous).unwrap().len());
    let db = &previous.database;
    let client = mock.client();
    let session = client.causal_session();
    session.observe(previous.clone()).await.unwrap();
    let mut watch =
        client.subscribe::<u64>(db, "app", "get", &json!({}), &SubscribeOptions::default());
    let first = watch.next().await.unwrap().unwrap();
    let mut observed = first.read_token.unwrap();
    // Both tokens fit individually. Their joined revision and position
    // need one more byte, which would prevent every subsequent causal read.
    assert_eq!(observed.encode().unwrap().len(), 8192);
    assert!(session.observe(observed.clone()).await.is_err());
    assert_eq!(session.token(db).await.as_ref(), Some(&previous));

    let next = watch.next().await.unwrap().unwrap();
    assert_eq!(next.revision, 100);
    assert_eq!(next.history, first.history);
    assert!(!next.reset);
    assert_eq!(next.read_token, None);
    observed.revision = Revision(next.revision);
    session.reset(db).await;
    assert!(session.observe(observed).await.is_err());
    assert_eq!(session.token(db).await, None);
}

#[tokio::test]
async fn resync_after_a_patch_gap_cannot_compare_unidentified_histories() {
    let mock = MockTransport::scripted([
        MockReply::events(concat!(
            "event: snapshot\ndata: {\"revision\":100,\"id\":1,\"value\":1}\n\n",
            "event: patch\ndata: {\"revision\":102,\"id\":3,\"base\":2,\"patch\":[]}\n\n",
        )),
        MockReply::events(concat!(
            "event: snapshot\ndata: {\"revision\":1,\"id\":1,\"value\":2}\n\n",
            "event: snapshot\ndata: {\"revision\":2,\"id\":2,\"value\":3}\n\n",
        )),
    ]);
    let options = SubscribeOptions {
        monotonic: true,
        max_reconnects: Some(0),
        ..SubscribeOptions::default()
    };
    let mut subscription = mock
        .client()
        .subscribe::<u64>("db", "app", "get", &json!({}), &options);
    for (revision, reset) in [(100, true), (1, true), (2, false)] {
        let update = subscription.next().await.unwrap().unwrap();
        assert_eq!((update.revision, update.reset), (revision, reset));
    }
}

#[tokio::test]
async fn undecodable_snapshots_cannot_change_the_monotonic_delivery_bound() {
    let frame = |incarnation: &str, revision: u64, value: serde_json::Value| {
        let body = json!({
            "revision": revision, "value": value,
            "history": {"group": "root", "incarnation": incarnation},
        });
        format!("event: snapshot\ndata: {body}\n\n")
    };
    for (history, revision) in [("9", 14), ("10", 1)] {
        let mock = MockTransport::scripted([
            MockReply::events(
                &(frame("9", 10, json!(10)) + &frame(history, revision, json!("bad"))),
            ),
            MockReply::events(&(frame("9", 5, json!(5)) + &frame("9", 11, json!(11)))),
        ]);
        let options = SubscribeOptions {
            monotonic: true,
            max_reconnects: Some(1),
            ..SubscribeOptions::default()
        };
        let mut subscription =
            mock.client()
                .subscribe::<u64>("db", "app", "get", &json!({}), &options);
        assert_eq!(subscription.next().await.unwrap().unwrap().revision, 10);
        assert!(matches!(
            subscription.next().await,
            Some(Err(FlowerError::Decode(_)))
        ));
        let update = subscription.next().await.unwrap().unwrap();
        assert_eq!((update.revision, update.reset), (11, true));
    }
}

#[tokio::test]
async fn suppressed_snapshots_do_not_consume_the_reset_or_refresh_the_reconnect_budget() {
    let frame = |revision: u64| {
        let body = json!({
            "revision": revision, "value": revision,
            "history": {"group": "root", "incarnation": "9"},
        });
        format!("event: snapshot\ndata: {body}\n\n")
    };
    let mock = MockTransport::scripted([
        MockReply::events(&frame(10)),
        MockReply::events(&(frame(9) + &frame(11))),
        MockReply::events(&frame(9)),
        MockReply::events(&frame(12)),
    ]);
    let options = SubscribeOptions {
        monotonic: true,
        max_reconnects: Some(1),
        ..SubscribeOptions::default()
    };
    let mut subscription = mock
        .client()
        .subscribe::<u64>("db", "app", "get", &json!({}), &options);
    for revision in [10, 11] {
        let update = subscription.next().await.unwrap().unwrap();
        assert_eq!((update.revision, update.reset), (revision, true));
    }
    assert!(subscription.next().await.is_none());
    assert_eq!(mock.requests().len(), 3);
}

#[tokio::test]
async fn monotonic_watches_reset_when_history_changes_and_surface_terminal_errors() {
    let first = "event: snapshot\ndata: {\"revision\":100,\"history\":{\"group\":\"root\",\"incarnation\":\"9\"},\"value\":\"old\"}\n\n";
    let second = "event: snapshot\ndata: {\"revision\":1,\"history\":{\"group\":\"root\",\"incarnation\":\"10\"},\"value\":\"new\"}\n\nevent: error\ndata: {\"ok\":false,\"code\":\"denied\",\"message\":\"revoked\",\"problem\":{\"status\":403,\"code\":\"denied\",\"message\":\"revoked\",\"origin\":\"authorization\",\"execution\":\"not_started\",\"retryable\":false}}\n\n";
    let mock = MockTransport::scripted([MockReply::events(first), MockReply::events(second)]);
    let options = SubscribeOptions {
        monotonic: true,
        max_reconnects: Some(2),
        ..SubscribeOptions::default()
    };
    let mut subscription =
        mock.client()
            .subscribe::<String>("db", "app", "get", &json!({}), &options);
    assert_eq!(subscription.next().await.unwrap().unwrap().revision, 100);
    let reset = subscription.next().await.unwrap().unwrap();
    assert_eq!(reset.value, "new");
    assert!(reset.reset);
    let error = subscription.next().await.unwrap().unwrap_err();
    assert!(error.is_auth());
    assert!(subscription.next().await.is_none());
}

#[tokio::test]
async fn typed_transactions_preserve_the_result_tuple_and_validate_participants() {
    let reply = MockReply::json(
        200,
        &json!({"ok":true,"value":["a",7],"revision":1,"position":2,"revisions":{"one":1,"two":1}}),
    );
    let mock = MockTransport::scripted([
        reply,
        MockReply::json(
            200,
            &json!({"ok":true,"value":[7,7],"revision":1,"position":2,"revisions":{"one":1,"two":1}}),
        ),
    ]);
    let other: MutationOp<Args, u64> = MutationOp::new("count");
    let args = Args { key: "a".into() };
    let tx = TypedTransaction::new()
        .step("one", "app", &PUT, &args)
        .unwrap()
        .step("two", "app", &other, &args)
        .unwrap();
    let encoded = serde_json::to_vec(&tx).unwrap();
    let restored: TypedTransaction<(String, u64)> = serde_json::from_slice(&encoded).unwrap();
    let result = restored
        .execute(&mock.client(), &CommandOptions::new())
        .await
        .unwrap();
    assert_eq!(result.values, ("a".into(), 7));
    assert_eq!(result.commit.request_id, tx.request_id());
    let error = restored
        .execute(&mock.client(), &CommandOptions::new())
        .await
        .unwrap_err();
    assert_eq!(error.execution, Execution::Decided);
    assert!(matches!(error.source.as_ref(), FlowerError::Decode(_)));
    assert!(
        TypedTransaction::new()
            .step("one", "app", &PUT, &args)
            .unwrap()
            .step("one", "app", &other, &args)
            .is_err()
    );
}

#[tokio::test(start_paused = true)]
async fn transaction_retry_refusals_cannot_rule_out_an_earlier_commit() {
    let tx = TypedTransaction::new()
        .step("db", "app", &PUT, &Args { key: "a".into() })
        .unwrap();
    for status in [403, 422, 200, 413] {
        let mock = MockTransport::scripted([
            MockReply::error(502, "bad_gateway", "lost reply"),
            MockReply::error(status, "denied", "refused before looking up the request"),
        ]);
        let error = tx
            .execute(&mock.client(), &CommandOptions::retrying())
            .await
            .unwrap_err();
        assert_eq!(error.execution, Execution::Unknown, "status {status}");
        assert_eq!(error.source.is_auth(), status == 403);
        assert!(matches!(
            error.source.as_ref(),
            FlowerError::RetryFailed {
                reason: error::RetryStop::Refused,
                attempts: 2,
                ..
            }
        ));
        let requests = mock.requests();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].json(), requests[1].json());
    }
}

#[tokio::test(start_paused = true)]
async fn a_replayed_transaction_abort_settles_a_lost_reply() {
    let tx = TypedTransaction::new()
        .step("db", "app", &PUT, &Args { key: "a".into() })
        .unwrap();
    for (status, code) in [(422, "declined"), (413, "transaction_too_large")] {
        let mock = MockTransport::scripted([
            MockReply::error(502, "bad_gateway", "lost reply"),
            MockReply::json(
                status,
                &json!({
                    "ok":false, "code":code, "message":"aborted", "duplicate":true,
                    "revision":0, "position":0
                }),
            ),
        ]);
        let error = tx
            .execute(&mock.client(), &CommandOptions::retrying())
            .await
            .unwrap_err();
        assert_eq!(error.execution, Execution::Decided);
        assert_eq!(error.source.code(), Some(code));
        if status == 413 {
            assert_eq!(error.source.problem().unwrap().status, 413);
        } else {
            assert!(matches!(
                error.source.as_ref(),
                FlowerError::Business { .. }
            ));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn contradictory_transaction_replays_do_not_settle_a_lost_reply() {
    let tx = TypedTransaction::new()
        .step("db", "app", &PUT, &Args { key: "a".into() })
        .unwrap();
    for (status, code) in [(422, "declined"), (413, "transaction_too_large")] {
        let replay = json!({
            "ok":false, "code":code, "message":"aborted", "duplicate":true,
            "revision":0, "position":0
        });
        let mut mutation = replay.clone();
        mutation["receipt_recorded"] = json!(true);
        let mut refused = replay.clone();
        refused["problem"] = json!({
            "status":status, "code":code, "message":"aborted", "origin":"authorization",
            "execution":"not_started", "retryable":false
        });
        let mut partial = replay;
        partial.as_object_mut().unwrap().remove("position");
        for body in [mutation, refused, partial] {
            let mock = MockTransport::scripted([
                MockReply::error(502, "bad_gateway", "lost reply"),
                MockReply::json(status, &body),
            ]);
            let error = tx
                .execute(&mock.client(), &CommandOptions::retrying())
                .await
                .unwrap_err();
            assert_eq!(error.execution, Execution::Unknown, "{body}");
            assert!(
                matches!(error.source.as_ref(), FlowerError::Decode(_)),
                "{body}"
            );
        }
    }
}

/// The old headerless transport must fail before discarding a consistency constraint.
struct Headerless;
#[async_trait::async_trait]
impl Transport for Headerless {
    async fn post(
        &self,
        _: &str,
        _: &[u8],
        _: Option<&Credentials>,
    ) -> Result<TransportResponse, FlowerError> {
        panic!("constraint was discarded")
    }
    async fn get(
        &self,
        _: &str,
        _: Option<&Credentials>,
    ) -> Result<TransportResponse, FlowerError> {
        panic!("constraint was discarded")
    }
    async fn post_stream(
        &self,
        _: &str,
        _: &[u8],
        _: Option<&Credentials>,
    ) -> Result<transport::StreamResponse, FlowerError> {
        unreachable!()
    }
}
#[tokio::test]
async fn headerless_transports_cannot_silently_drop_staleness_bounds() {
    let client = FlowerClient::builder("http://unused")
        .transport(Arc::new(Headerless))
        .build()
        .unwrap();
    let error = client
        .query_value(
            "db",
            "app",
            "get",
            &json!({}),
            &RequestOptions::new().max_staleness(Duration::ZERO),
        )
        .await
        .unwrap_err();
    assert!(matches!(error, FlowerError::Unsupported(_)));
}

#[tokio::test]
async fn typed_lease_operations_keep_the_queue_and_secret_bound_to_the_claim() {
    let mock = MockTransport::scripted([
        MockReply::json(
            200,
            &json!({"ok":true,"items":[{"id":"job","token":"secret","payload":"invoice","attempts":1,"fence":7}]}),
        ),
        MockReply::json(200, &json!({"ok":true})),
        MockReply::json(200, &json!({"ok":true})),
    ]);
    let queue = flower_sdk::queue::TypedQueue::<String, String>::new("mail");
    let claim = mock
        .client()
        .claim_typed("db", &queue, &QueuePoll::default(), &RequestOptions::new())
        .await
        .unwrap()
        .pop()
        .unwrap()
        .unwrap();
    assert_eq!(claim.payload, "invoice");
    assert_eq!(claim.lease.fence(), 7);
    claim
        .lease
        .heartbeat(Duration::from_secs(12), &RequestOptions::new())
        .await
        .unwrap();
    claim
        .lease
        .complete_with(&"sent".to_string(), &RequestOptions::new())
        .await
        .unwrap();
    let requests = mock.requests();
    assert_eq!(requests[1].json()["lease_ms"], 12000);
    assert_eq!(requests[2].json()["result"], "sent");
    for request in &requests[1..] {
        assert_eq!(request.json()["db"], "db");
        assert_eq!(request.json()["queue"], "mail");
        assert_eq!(request.json()["id"], "job");
        assert_eq!(request.json()["token"], "secret");
    }
}

#[tokio::test(start_paused = true)]
async fn a_watch_backs_off_when_connections_end_without_a_snapshot() {
    let mock = MockTransport::scripted([
        MockReply::events(""),
        MockReply::events(": heartbeat\n\n"),
        MockReply::events("event: snapshot\ndata: {\"revision\":1,\"value\":7}\n\n"),
    ]);
    let options = SubscribeOptions {
        retry: RetryPolicy::default()
            .delays(Duration::from_secs(2), Duration::from_secs(2))
            .into(),
        ..Default::default()
    };
    let mut subscription = mock
        .client()
        .subscribe::<u64>("db", "app", "get", &json!({}), &options);
    let start = tokio::time::Instant::now();
    assert_eq!(subscription.next().await.unwrap().unwrap().value, 7);
    assert!(start.elapsed() >= Duration::from_secs(2));
    assert_eq!(mock.requests().len(), 3);
}

#[tokio::test(start_paused = true)]
async fn watch_reconnect_respects_a_longer_delay_in_the_refusal_body() {
    let mut reply = MockReply::json(
        503,
        &json!({"ok":false, "code":"overloaded", "message":"full", "retry_after_ms":2500}),
    );
    reply.retry_after_ms = Some(1000);
    let mock = MockTransport::scripted([
        reply,
        MockReply::events("event: snapshot\ndata: {\"revision\":1,\"value\":7}\n\n"),
    ]);
    let mut subscription =
        mock.client()
            .subscribe::<u64>("db", "app", "get", &json!({}), &Default::default());
    let start = tokio::time::Instant::now();
    // Another select! branch wins during backoff. The next poll must
    // honor the original retry time even though the future was dropped.
    {
        let mut next = std::pin::pin!(subscription.next());
        assert!(futures_util::poll!(&mut next).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    assert_eq!(subscription.next().await.unwrap().unwrap().value, 7);
    assert!(start.elapsed() >= Duration::from_millis(2500));
    assert!(start.elapsed() < Duration::from_millis(3500));
}

#[tokio::test(start_paused = true)]
async fn cancellation_interrupts_a_pending_watch_backoff() {
    let mock = MockTransport::scripted([MockReply::overloaded(Some(60_000))]);
    let cancel = CancellationToken::new();
    let mut options = SubscribeOptions::default();
    options.watch.cancel = Some(cancel.clone());
    let mut subscription = mock
        .client()
        .subscribe::<u64>("db", "app", "get", &json!({}), &options);
    {
        let mut next = std::pin::pin!(subscription.next());
        assert!(futures_util::poll!(&mut next).is_pending());
        cancel.cancel();
        assert!(matches!(
            futures_util::poll!(&mut next),
            std::task::Poll::Ready(Some(Err(FlowerError::Cancelled)))
        ));
    }
    assert!(subscription.next().await.is_none());
    assert_eq!(mock.requests().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn watch_denials_end_the_subscription_even_with_conflicting_retry_advice() {
    for (status, origin) in [(403, "host"), (503, "authorization")] {
        let mock = MockTransport::scripted([
            MockReply::json(
                status,
                &json!({"ok":false, "code":"denied", "message":"revoked", "problem":{
                    "status":status, "code":"denied", "message":"revoked", "origin":origin,
                    "execution":"not_started", "retryable":true
                }}),
            ),
            MockReply::events("event: snapshot\ndata: {\"revision\":1,\"value\":1}\n\n"),
        ]);
        let mut subscription =
            mock.client()
                .subscribe::<u64>("db", "app", "get", &json!({}), &Default::default());
        let error = subscription.next().await.unwrap().unwrap_err();
        assert!(error.is_auth());
        assert!(!error.is_transient());
        assert_eq!(error.code(), Some("denied"));
        assert!(subscription.next().await.is_none());
        assert_eq!(mock.requests().len(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn an_incomplete_terminal_refusal_still_ends_the_subscription() {
    for (status, gap, drop_poll) in [
        (400, false, false),
        (404, true, false),
        (422, false, true),
        (401, false, false),
        (403, true, false),
        (401, false, true),
        (403, true, true),
    ] {
        let (mut refusal, handle) = MockReply::event_stream("{");
        refusal.status = status;
        let mut replies = Vec::new();
        if gap {
            replies.push(MockReply::events(
                "event: patch\ndata: {\"revision\":2,\"id\":2,\"base\":1,\"patch\":[]}\n\n",
            ));
        } else if !drop_poll {
            handle.fail("body interrupted");
        }
        replies.push(refusal);
        replies.push(MockReply::events(
            "event: snapshot\ndata: {\"revision\":3,\"value\":3}\n\n",
        ));
        let mock = MockTransport::scripted(replies);
        let options = SubscribeOptions {
            watch: watch::WatchOptions {
                timeout: Some(Duration::from_secs(2)),
                ..Default::default()
            },
            stall_timeout: Duration::from_secs(1),
            max_reconnects: Some(1),
            ..Default::default()
        };
        let mut subscription =
            mock.client()
                .subscribe::<u64>("db", "app", "get", &json!({}), &options);
        if drop_poll {
            // A competing select! branch wins after the headers arrived.
            let mut next = std::pin::pin!(subscription.next());
            assert!(futures_util::poll!(&mut next).is_pending());
        }
        let error = subscription.next().await.unwrap().unwrap_err();
        assert_eq!(error.is_auth(), matches!(status, 401 | 403), "{error:?}");
        assert!(!error.is_transient());
        assert_eq!(error.problem().unwrap().status, status);
        assert!(subscription.next().await.is_none());
        assert_eq!(mock.requests().len(), if gap { 2 } else { 1 });
        assert!(!handle.open());
    }
}

#[tokio::test(start_paused = true)]
async fn dropping_a_watch_refusal_body_does_not_bypass_the_reconnect_policy() {
    for (status, retries) in [(429, 0), (503, 1)] {
        let (mut refusal, held) = MockReply::event_stream("{");
        refusal.status = status;
        let mock = MockTransport::scripted([
            refusal,
            MockReply::events("event: snapshot\ndata: {\"revision\":1,\"value\":7}\n\n"),
        ]);
        let options = SubscribeOptions {
            max_reconnects: Some(retries),
            retry: RetryPolicy::default()
                .delays(Duration::from_secs(2), Duration::from_secs(2))
                .into(),
            ..Default::default()
        };
        let mut subscription =
            mock.client()
                .subscribe::<u64>("db", "app", "get", &json!({}), &options);
        {
            // A competing select! branch wins after the HTTP status arrived.
            let mut next = std::pin::pin!(subscription.next());
            assert!(futures_util::poll!(&mut next).is_pending());
        }
        assert!(!held.open());
        let start = tokio::time::Instant::now();
        let result = subscription.next().await.unwrap();
        if retries == 0 {
            assert_eq!(result.unwrap_err().problem().unwrap().status, status);
            assert!(subscription.next().await.is_none());
            assert_eq!(mock.requests().len(), 1);
        } else {
            assert_eq!(result.unwrap().value, 7);
            assert!(start.elapsed() >= Duration::from_secs(1));
            assert_eq!(mock.requests().len(), 2);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn dropped_polls_and_empty_chunks_do_not_restart_the_watch_stall_timeout() {
    let (silent, handle) = MockReply::event_stream("");
    let mock = MockTransport::scripted([silent]);
    let options = SubscribeOptions {
        stall_timeout: Duration::from_secs(5),
        max_reconnects: Some(0),
        ..Default::default()
    };
    let mut subscription = mock
        .client()
        .subscribe::<u64>("db", "app", "get", &json!({}), &options);
    let start = tokio::time::Instant::now();
    for second in 0..4 {
        if second == 2 {
            assert!(handle.push(""));
        }
        let mut next = std::pin::pin!(subscription.next());
        assert!(futures_util::poll!(&mut next).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    assert!(subscription.next().await.unwrap().unwrap_err().is_timeout());
    assert!(!handle.open());
    assert!(start.elapsed() >= Duration::from_secs(5));
    assert!(start.elapsed() < Duration::from_secs(6));
}

#[tokio::test(start_paused = true)]
async fn a_late_watch_chunk_cannot_revive_a_stalled_connection() {
    for drop_poll in [false, true] {
        check_late_chunk(drop_poll).await;
    }
}

async fn check_late_chunk(drop_poll: bool) {
    let (silent, handle) = MockReply::event_stream("");
    let mock = MockTransport::scripted([
        silent,
        MockReply::events("event: snapshot\ndata: {\"revision\":2,\"value\":2}\n\n"),
    ]);
    let options = SubscribeOptions {
        stall_timeout: Duration::from_secs(5),
        max_reconnects: Some(1),
        ..Default::default()
    };
    let mut subscription = mock
        .client()
        .subscribe::<u64>("db", "app", "get", &json!({}), &options);
    let mut next = Box::pin(subscription.next());
    assert!(futures_util::poll!(&mut next).is_pending());
    if drop_poll {
        drop(next);
        next = Box::pin(subscription.next());
    }
    tokio::time::advance(Duration::from_secs(6)).await;
    assert!(handle.push("event: snapshot\ndata: {\"revision\":1,\"value\":1}\n\n"));
    let update = next.await.unwrap().unwrap();
    assert_eq!(update.value, 2);
    assert!(update.reset);
    assert!(!handle.open());
    assert_eq!(mock.requests().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_pending_query_does_not_accept_a_reply_past_its_deadline() {
    let (reply, handle) = MockReply::event_stream("");
    let mock = MockTransport::scripted([reply]);
    let client = mock.client();
    let args = json!({});
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    let options = RequestOptions::new().deadline(deadline.into_std());
    let mut next = std::pin::pin!(client.query_value("db", "app", "get", &args, &options));
    assert!(futures_util::poll!(&mut next).is_pending());
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(handle.push(r#"{"ok":true,"value":7}"#));
    drop(handle);
    assert!(matches!(next.await, Err(FlowerError::Timeout)));
}

#[tokio::test(start_paused = true)]
async fn watch_reconnect_keeps_retry_after_on_forwards_and_interrupted_bodies() {
    let (mut truncated, handle) = MockReply::event_stream("{");
    truncated.status = 429;
    handle.fail("truncated");
    for mut reply in [truncated, MockReply::forward(Some(2))] {
        reply.retry_after_ms = Some(5_000);
        let mock = MockTransport::scripted([
            reply,
            MockReply::events("event: snapshot\ndata: {\"revision\":1,\"value\":7}\n\n"),
        ]);
        let mut subscription = mock.client().subscribe::<u64>(
            "db",
            "app",
            "get",
            &json!({}),
            &SubscribeOptions::default(),
        );
        let start = tokio::time::Instant::now();
        assert_eq!(subscription.next().await.unwrap().unwrap().value, 7);
        assert!(start.elapsed() >= Duration::from_secs(5));
    }
}

#[tokio::test(start_paused = true)]
async fn watch_connect_limits_include_a_stalled_error_body() {
    for cancel in [false, true] {
        let (mut reply, handle) = MockReply::event_stream("{");
        reply.status = 503;
        let client = MockTransport::scripted([reply]).client();
        let token = CancellationToken::new();
        let timeout = Duration::from_secs(2);
        let options = watch::WatchOptions {
            timeout: Some(timeout),
            cancel: Some(token.clone()),
            ..Default::default()
        };
        let args = json!({});
        let mut opening = std::pin::pin!(client.watch_deltas("db", "app", "get", &args, &options));
        assert!(futures_util::poll!(&mut opening).is_pending());
        if cancel {
            token.cancel();
        } else {
            tokio::time::advance(timeout).await;
        }
        let result = futures_util::poll!(&mut opening);
        assert!(matches!(
            (cancel, result),
            (true, std::task::Poll::Ready(Err(FlowerError::Cancelled)))
                | (false, std::task::Poll::Ready(Err(FlowerError::Timeout)))
        ));
        assert!(!handle.open());
    }
}

#[tokio::test]
async fn cancelling_a_watch_closes_its_stream_and_ends_after_one_error() {
    let (reply, handle) =
        MockReply::event_stream("event: snapshot\ndata: {\"revision\":1,\"value\":\"one\"}\n\n");
    let mock = MockTransport::scripted([reply]);
    let cancel = CancellationToken::new();
    let options = watch::WatchOptions {
        cancel: Some(cancel.clone()),
        ..watch::WatchOptions::default()
    };
    let mut watch = mock
        .client()
        .watch::<String>("db", "app", "get", &json!({}), &options)
        .await
        .unwrap();
    assert_eq!(watch.next().await.unwrap().unwrap().value, "one");
    cancel.cancel();
    assert!(matches!(
        watch.next().await,
        Some(Err(FlowerError::Cancelled))
    ));
    assert!(!handle.open());
    assert!(watch.next().await.is_none());
}
