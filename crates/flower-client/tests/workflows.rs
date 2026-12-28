extern crate alloc;
use flower_client::{
    outbox::MemoryCommandStore,
    testing::{MockReply, MockTransport},
    *,
};
use flower_sdk::{FlowerType, MutationOp, QueryOp};
use serde_json::json;
use std::{
    io::Write,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(FlowerType)]
struct Args {
    key: String,
}
#[derive(FlowerType)]
struct ChangedArgs {
    key: u64,
}
#[derive(FlowerType)]
struct RenamedArgs {
    key: String,
}
const PUT: MutationOp<Args, String> = MutationOp::new("put");
const GET: QueryOp<Args, String> = QueryOp::new("get");
fn prepare(scope: &ModuleClient) -> PreparedCommand<String> {
    scope
        .prepare_with_identity(
            &PUT,
            &Args { key: "one".into() },
            &RetryIdentity {
                incarnation: 9,
                epoch: 2,
                min_epoch: 1,
                epoch_ms: None,
                initialized: true,
            },
        )
        .unwrap()
}
fn token(db: &str, revision: u64) -> ReadToken {
    ReadToken {
        version: 1,
        database: db.into(),
        group: "east".into(),
        incarnation: Incarnation(9),
        revision: Revision(revision),
        position: LogPosition(revision * 2),
    }
}
fn query_reply(db: &str, revision: u64, value: &str) -> MockReply {
    MockReply::ok(json!(value)).with_header(
        flower_protocol::TOKEN_HEADER,
        &token(db, revision).encode().unwrap(),
    )
}

#[tokio::test]
async fn a_zero_attempt_timeout_keeps_unsent_commands_pending() {
    let mock = MockTransport::scripted([MockReply::ok(json!("done"))]);
    let scope = mock.client().database("db").module("app");
    let command = prepare(&scope);
    let outbox = CommandOutbox::new(Arc::new(MemoryCommandStore::default()));
    let handle = outbox.enqueue(&scope, &PUT, &command).await.unwrap();
    let options = CommandOptions::new().timeout(Duration::ZERO);
    let error = handle.execute(&options).await.unwrap_err();
    assert!(matches!(error, OutboxError::Command(ref error)
        if error.execution == Execution::NotStarted && error.source.source().is_timeout()));
    assert!(mock.requests().is_empty());
    assert_eq!(
        handle.status().await.unwrap().status,
        CommandStatus::Pending
    );
    let result = handle.execute(&CommandOptions::new()).await.unwrap();
    assert_eq!(result.value, "done");
    assert_eq!(mock.requests().len(), 1);
}

#[tokio::test]
async fn durable_unknown_delivery_recovers_the_exact_command_and_caches_the_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.journal");
    let mock = MockTransport::scripted([
        MockReply::hang(),
        MockReply::json(
            200,
            &json!({"ok":true,"value":"done","revision":7,"position":12,"duplicate":true}),
        ),
    ]);
    let scope = mock.client().database("db").module("app");
    let command = prepare(&scope);
    let outbox = CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
    let handle = outbox.enqueue(&scope, &PUT, &command).await.unwrap();
    let mut updates = handle.updates().await.unwrap();
    assert_eq!(updates.borrow().status, CommandStatus::Pending);
    assert!(mock.requests().is_empty());
    let error = handle
        .execute(&CommandOptions::new().timeout(Duration::from_millis(5)))
        .await
        .unwrap_err();
    assert!(
        matches!(error, OutboxError::Command(ref error) if error.execution==Execution::Unknown)
    );
    updates.changed().await.unwrap();
    assert_eq!(updates.borrow().status, CommandStatus::Unknown);
    assert_eq!(handle.status().await.unwrap().attempts, 1);
    drop(handle);
    drop(outbox);
    let recovered = CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
    let handle = recovered
        .resume(&scope, &PUT, command.request_id())
        .await
        .unwrap();
    assert!(handle.execute(&CommandOptions::new()).await.is_err());
    assert_eq!(mock.requests().len(), 1);
    let result = handle
        .retry_uncertain(&CommandOptions::new())
        .await
        .unwrap();
    assert_eq!(result.value, "done");
    assert!(result.duplicate);
    assert_eq!(result.request_id, command.request_id());
    assert_eq!(handle.status().await.unwrap().attempts, 2);
    assert_eq!(
        handle.execute(&CommandOptions::new()).await.unwrap().value,
        "done"
    );
    let requests = mock.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].json(), requests[1].json());
}

#[tokio::test]
async fn journal_wrappers_do_not_reduce_the_depth_of_a_durable_command() {
    use flower_sdk::Value;
    const ECHO: MutationOp<Value, Value> = MutationOp::new("echo");
    // The prepared command, journal and call envelope all wrap the value.
    let leaf = Value::String(r#"quoted \" [[[[[[[[[[[ {"#.into());
    let args = (0..flower_sdk::value::MAX_VALUE_DEPTH).fold(leaf, |v, _| Value::Array(vec![v]));
    let json = flower_protocol::json::to_json(&args).unwrap();
    let mock = MockTransport::scripted([MockReply::ok(json.clone())]);
    let scope = mock.client().database("db").module("app");
    let command = scope
        .prepare_with_identity(
            &ECHO,
            &args,
            &RetryIdentity {
                incarnation: 9,
                epoch: 2,
                min_epoch: 1,
                epoch_ms: None,
                initialized: true,
            },
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.journal");
    let open = || CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
    open().enqueue(&scope, &ECHO, &command).await.unwrap();
    for _ in 0..2 {
        let handle = open()
            .resume(&scope, &ECHO, command.request_id())
            .await
            .unwrap();
        let outcome = handle.execute(&CommandOptions::new()).await.unwrap();
        assert_eq!(outcome.value, args);
    }
    assert_eq!(mock.requests().len(), 1);
    assert_eq!(mock.requests()[0].json()["args"], json);
}

#[test]
fn legacy_commands_and_transaction_steps_restore_deep_arguments() {
    use flower_sdk::Value;
    const ECHO: MutationOp<Value, Value> = MutationOp::new("echo");
    let args =
        (0..flower_sdk::value::MAX_VALUE_DEPTH).fold(Value::Null, |v, _| Value::Array(vec![v]));
    let scope = MockTransport::scripted([])
        .client()
        .database("db")
        .module("app");
    let legacy = json!({
        "version": 1, "database": "db", "module": "app", "method": "echo",
        "args": flower_protocol::json::to_json(&args).unwrap(),
        "request_id": prepare(&scope).request_id(),
    });
    let command = scope
        .migrate_legacy(&ECHO, &serde_json::to_vec(&legacy).unwrap())
        .unwrap();
    assert_eq!(
        serde_json::to_value(command).unwrap()["args"],
        legacy["args"]
    );

    let original = TypedTransaction::new()
        .step("db", "app", &ECHO, &args)
        .unwrap();
    let template = TypedTransaction::new()
        .step("db", "app", &ECHO, &Value::Null)
        .unwrap();
    let bytes = serde_json::to_vec(&original).unwrap();
    let restored = template.restore(&bytes).unwrap();
    assert_eq!(serde_json::to_vec(&restored).unwrap(), bytes);
}

#[tokio::test]
async fn null_problem_details_cannot_invalidate_the_outbox_checksum() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.journal");
    let mock = MockTransport::scripted([MockReply::json(
        502,
        &json!({"ok":false, "code":"gateway", "message":"lost reply", "details":null}),
    )]);
    let scope = mock.client().database("db").module("app");
    let open = || CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
    let handle = open()
        .enqueue(&scope, &PUT, &prepare(&scope))
        .await
        .unwrap();
    handle.execute(&CommandOptions::new()).await.unwrap_err();
    let records = open().records().await.unwrap();
    assert_eq!(records[0].status, CommandStatus::Unknown);
    let failure = records[0].failure.as_ref().unwrap();
    let problem = failure.source.problem().unwrap();
    assert_eq!(problem.code, "gateway");
    assert_eq!(problem.details, Some(serde_json::Value::Null));
}

#[tokio::test]
async fn unreadable_reconciliation_evidence_does_not_break_journal_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.journal");
    let mock = MockTransport::scripted([MockReply::failure("epoch_retired", "expired", None)]);
    let scope = mock.client().database("db").module("app");
    let command = prepare(&scope);
    let open = || CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
    let handle = open().enqueue(&scope, &PUT, &command).await.unwrap();
    handle.execute(&CommandOptions::new()).await.unwrap_err();
    let before = std::fs::read(&path).unwrap();
    let deep = (0..=flower_sdk::value::MAX_VALUE_DEPTH).fold(serde_json::Value::Null, |v, _| {
        serde_json::Value::Array(vec![v])
    });
    let mut invalid = vec![deep];
    // With serde_json/arbitrary_precision, reconciliation can supply an
    // integer whose exact value the journal's guest JSON decoder cannot keep.
    let wide = "18446744073709551617";
    let value = serde_json::from_str(wide).unwrap();
    if value != flower_protocol::json::parse_json(wide.as_bytes()).unwrap() {
        invalid.push(value);
    }
    for value in invalid {
        let result = CommandResult {
            value,
            revision: Revision(7),
            position: LogPosition(12),
            duplicate: true,
            request_id: command.request_id().into(),
            read_token: None,
        };
        assert!(matches!(
            handle
                .resolve(Resolution::Succeeded(Box::new(result)), "lookup")
                .await,
            Err(OutboxError::Store(_))
        ));
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let records = open().records().await.unwrap();
        assert_eq!(records[0].status, CommandStatus::Unresolved);
    }
}

#[tokio::test]
async fn durable_commands_preserve_literal_json_in_arguments_and_results() {
    use flower_sdk::Value;
    const ECHO: MutationOp<Value, Value> = MutationOp::new("echo");
    let json = json!({"nested": [{"$serde_json::private::RawValue": "42"}]});
    let args = flower_protocol::json::from_json(&json).unwrap();
    let mock = MockTransport::scripted([MockReply::ok(json.clone())]);
    let scope = mock.client().database("db").module("app");
    let legacy = json!({
        "version": 1, "database": "db", "module": "app", "method": "echo",
        "args": json, "request_id": prepare(&scope).request_id(),
        "expected_revision": 7,
    });
    let command = scope
        .migrate_legacy(&ECHO, &serde_json::to_vec(&legacy).unwrap())
        .unwrap();
    assert_eq!(serde_json::to_value(&command).unwrap()["args"], json);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.journal");
    let open = || CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
    open().enqueue(&scope, &ECHO, &command).await.unwrap();
    for _ in 0..2 {
        let handle = open()
            .resume(&scope, &ECHO, command.request_id())
            .await
            .unwrap();
        let outcome = handle.execute(&CommandOptions::new()).await.unwrap();
        assert_eq!(outcome.request_id, legacy["request_id"]);
        assert_eq!(outcome.value, args);
    }
    let requests = mock.requests();
    assert_eq!(requests.len(), 1);
    let sent = flower_protocol::json::parse_json(&requests[0].body).unwrap();
    assert_eq!(sent["args"], json);
    assert_eq!(sent["idempotency_key"], legacy["request_id"]);
    assert_eq!(sent["expected_revision"], 7);
}

struct TestStore {
    inner: MemoryCommandStore,
    status: CommandStatus,
    armed: AtomicBool,
    yield_after_write: bool,
}
#[async_trait::async_trait]
impl CommandStore for TestStore {
    async fn get(&self, id: &str) -> Result<Option<CommandRecord>, StoreError> {
        self.inner.get(id).await
    }
    async fn list(&self) -> Result<Vec<CommandRecord>, StoreError> {
        self.inner.list().await
    }
    async fn insert(&self, record: CommandRecord) -> Result<CommandRecord, StoreError> {
        self.inner.insert(record).await
    }
    async fn compare_exchange(
        &self,
        expected: u64,
        record: CommandRecord,
    ) -> Result<bool, StoreError> {
        if record.status == self.status && self.armed.swap(false, Ordering::SeqCst) {
            if self.yield_after_write {
                let changed = self.inner.compare_exchange(expected, record).await?;
                tokio::task::yield_now().await;
                return Ok(changed);
            }
            return Err(StoreError::message("simulated durable write failure"));
        }
        self.inner.compare_exchange(expected, record).await
    }
}
#[tokio::test]
async fn a_failed_pre_send_persist_never_submits_and_a_failed_receipt_persist_is_recoverable() {
    for status in [CommandStatus::Sending, CommandStatus::Succeeded] {
        let mock =
            MockTransport::scripted([MockReply::ok(json!("done")), MockReply::ok(json!("done"))]);
        let scope = mock.client().database("db").module("app");
        let command = prepare(&scope);
        let store = Arc::new(TestStore {
            inner: MemoryCommandStore::default(),
            status,
            armed: AtomicBool::new(true),
            yield_after_write: false,
        });
        let outbox = CommandOutbox::new(store);
        let handle = outbox.enqueue(&scope, &PUT, &command).await.unwrap();
        assert!(matches!(
            handle.execute(&CommandOptions::new()).await,
            Err(OutboxError::Store(_))
        ));
        let expected_requests = usize::from(status == CommandStatus::Succeeded);
        assert_eq!(mock.requests().len(), expected_requests);
        assert_eq!(
            handle.status().await.unwrap().status,
            if expected_requests == 0 {
                CommandStatus::Pending
            } else {
                CommandStatus::Sending
            }
        );
        let resumed = outbox
            .resume(&scope, &PUT, command.request_id())
            .await
            .unwrap();
        assert_eq!(
            resumed
                .retry_uncertain(&CommandOptions::new())
                .await
                .unwrap()
                .value,
            "done"
        );
        for request in mock.requests() {
            assert_eq!(request.json()["idempotency_key"], command.request_id());
        }
    }
}

#[tokio::test]
async fn recorded_guest_refusals_survive_a_native_outbox_reopen() {
    for code in ["wrong_history", "identity_conflict", "queue_purging"] {
        for replay in [false, true] {
            let mut body = json!({
                "ok": false, "code": code, "message": "guest refused",
                "details": {"source": "guest"}, "revision": 8, "position": 11,
                "duplicate": replay
            });
            // The first refusal is certified explicitly. Older servers can
            // also prove it by replaying the recorded outcome for this key.
            if !replay {
                body["receipt_recorded"] = true.into();
            }
            let mock = MockTransport::scripted([MockReply::json(422, &body)]);
            let scope = mock.client().database("db").module("app");
            let command = prepare(&scope);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("commands.journal");
            let outbox = CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
            let handle = outbox.enqueue(&scope, &PUT, &command).await.unwrap();
            handle.execute(&CommandOptions::new()).await.unwrap_err();
            drop(handle);
            drop(outbox);
            let outbox = CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
            let handle = outbox
                .resume(&scope, &PUT, command.request_id())
                .await
                .unwrap();
            let record = handle.status().await.unwrap();
            assert_eq!(record.status, CommandStatus::Rejected, "{code}");
            let failure = record.failure.unwrap();
            assert_eq!(failure.execution, Execution::Decided);
            assert!(!failure.source.is_transient());
            assert!(matches!(failure.source, FlowerError::Business {
                receipt_recorded: true, revision: Some(8), position: Some(11),
                details: Some(details), ..
            } if details == json!({"source": "guest"})));
            handle.execute(&CommandOptions::new()).await.unwrap_err();
            assert_eq!(mock.requests().len(), 1);
        }
    }
}

#[tokio::test]
async fn an_identity_conflict_on_retry_leaves_the_original_delivery_unresolved() {
    let mock = MockTransport::scripted([
        MockReply::hang(),
        MockReply::failure("identity_conflict", "different principal", None),
    ]);
    let scope = mock.client().database("db").module("app");
    let handle = CommandOutbox::new(Arc::new(MemoryCommandStore::default()))
        .enqueue(&scope, &PUT, &prepare(&scope))
        .await
        .unwrap();
    handle
        .execute(&CommandOptions::new().timeout(Duration::from_millis(5)))
        .await
        .unwrap_err();
    assert_eq!(
        handle.status().await.unwrap().status,
        CommandStatus::Unknown
    );
    handle
        .retry_uncertain(&CommandOptions::new())
        .await
        .unwrap_err();
    let record = handle.status().await.unwrap();
    assert_eq!(record.status, CommandStatus::Unresolved);
    assert_eq!(record.failure.unwrap().execution, Execution::Unknown);
}

#[tokio::test(start_paused = true)]
async fn an_unrecorded_refusal_cannot_decide_an_uncertain_outbox_delivery() {
    for automatic in [false, true] {
        for status in [200, 422, 403] {
            let mock = MockTransport::scripted([
                MockReply::error(502, "bad_gateway", "lost reply"),
                MockReply::error(status, "deadline_exceeded", "authorization timed out"),
                MockReply::error(502, "bad_gateway", "lost reply"),
                MockReply::json(
                    422,
                    &json!({
                        "ok": false, "code": "deadline_exceeded", "message": "guest refused",
                        "revision": 8, "position": 11, "receipt_recorded": true
                    }),
                ),
            ]);
            let scope = mock.client().database("db").module("app");
            let handle = CommandOutbox::new(Arc::new(MemoryCommandStore::default()))
                .enqueue(&scope, &PUT, &prepare(&scope))
                .await
                .unwrap();
            let options = CommandOptions::new();
            let error = if automatic {
                handle
                    .execute(&CommandOptions::retrying())
                    .await
                    .unwrap_err()
            } else {
                handle.execute(&options).await.unwrap_err();
                handle.retry_uncertain(&options).await.unwrap_err()
            };
            assert!(
                matches!(error, OutboxError::Command(error) if error.execution == Execution::Unknown)
            );
            let record = handle.status().await.unwrap();
            assert_eq!(record.status, CommandStatus::Unknown);
            let failure = record.failure.unwrap();
            assert_eq!(failure.execution, Execution::Unknown);
            assert_eq!(failure.source.code(), Some("deadline_exceeded"));
            assert_eq!(failure.source.is_auth(), status == 403);
            if automatic {
                assert!(matches!(
                    failure.source,
                    FlowerError::RetryFailed {
                        attempts: 2,
                        execution: Execution::Unknown,
                        ..
                    }
                ));
            }
            handle.execute(&options).await.unwrap_err();
            assert_eq!(mock.requests().len(), 2);

            // A recorded refusal settles even a second lost attempt.
            handle
                .retry_uncertain(&CommandOptions::retrying())
                .await
                .unwrap_err();
            let record = handle.status().await.unwrap();
            assert_eq!(record.status, CommandStatus::Rejected);
            assert_eq!(record.failure.unwrap().execution, Execution::Decided);
            let requests = mock.requests();
            assert_eq!(requests.len(), 4);
            assert!(
                requests
                    .iter()
                    .all(|request| request.body == requests[0].body)
            );
        }
    }
}

#[tokio::test]
async fn an_uncertified_history_refusal_does_not_decide_a_native_outbox_command() {
    let mock = MockTransport::scripted([MockReply::json(
        422,
        &json!({
            "ok": false, "code": "wrong_history", "message": "history changed",
            "revision": 8, "position": 11, "duplicate": false
        }),
    )]);
    let scope = mock.client().database("db").module("app");
    let handle = CommandOutbox::new(Arc::new(MemoryCommandStore::default()))
        .enqueue(&scope, &PUT, &prepare(&scope))
        .await
        .unwrap();
    handle.execute(&CommandOptions::new()).await.unwrap_err();
    let record = handle.status().await.unwrap();
    assert_eq!(record.status, CommandStatus::Unresolved);
    assert_eq!(record.failure.unwrap().execution, Execution::Unknown);
}

#[tokio::test]
async fn partial_replay_receipts_cannot_reject_an_outbox_command() {
    for fields in [
        json!({"duplicate": true, "position": 11}),
        json!({"duplicate": true}),
        json!({"duplicate": true, "revision": 3}),
    ] {
        let mut body = json!({"ok": false, "code": "declined", "message": "refused"});
        body.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let mock = MockTransport::scripted([MockReply::json(422, &body)]);
        let scope = mock.client().database("db").module("app");
        let handle = CommandOutbox::new(Arc::new(MemoryCommandStore::default()))
            .enqueue(&scope, &PUT, &prepare(&scope))
            .await
            .unwrap();
        handle.execute(&CommandOptions::new()).await.unwrap_err();
        let record = handle.status().await.unwrap();
        assert_eq!(record.status, CommandStatus::Unknown, "{body}");
        assert!(matches!(
            record.failure.unwrap().source,
            FlowerError::Decode(_)
        ));
    }
}

#[tokio::test]
async fn contradictory_proof_cannot_decide_a_native_mutation() {
    for (status, code, origin, explicit) in [
        (422, "wrong_history", "admission", false),
        (422, "wrong_history", "admission", true),
        (200, "overloaded", "admission", false),
        (200, "queue_purging", "host", false),
        (422, "queue_purging", "host", false),
    ] {
        let mut body = json!({
            "ok": false, "code": code, "message": "refused", "revision": 3,
            "position": 11, "duplicate": !explicit,
            "problem": {"status": status, "code": code, "message": "refused",
                        "origin": origin, "execution": "not_started", "retryable": false}
        });
        if explicit {
            body["receipt_recorded"] = true.into();
        }
        let mock = MockTransport::scripted([MockReply::json(status, &body)]);
        let scope = mock.client().database("db").module("app");
        let error = scope
            .execute(&prepare(&scope), &CommandOptions::new())
            .await
            .unwrap_err();
        assert_eq!(error.execution, Execution::Unknown, "{status} {code}");
        assert!(matches!(error.source.source(), FlowerError::Decode(_)));
    }
}

#[tokio::test]
async fn contradictory_refusal_tokens_cannot_settle_an_outbox_command() {
    let refusal = |db: &str, revision: u64, position: u64, duplicate: bool| {
        let mut observed = token(db, revision);
        observed.position = LogPosition(position);
        MockReply::json(
            422,
            &json!({
                "ok": false, "code": "declined", "message": "refused",
                "receipt_recorded": true, "revision": 3, "position": 6,
                "duplicate": duplicate, "read_token": observed,
            }),
        )
    };
    let mock = MockTransport::scripted([
        refusal("other", 3, 6, false),
        refusal("db", 2, 6, true),
        refusal("db", 3, 0, false),
        refusal("db", 3, 5, true),
        refusal("db", 3, 0, true).with_header(
            flower_protocol::TOKEN_HEADER,
            &token("db", 3).encode().unwrap(),
        ),
        refusal("db", 3, 0, true),
    ]);
    let scope = mock.client().database("db").module("app");
    let handle = CommandOutbox::new(Arc::new(MemoryCommandStore::default()))
        .enqueue(&scope, &PUT, &prepare(&scope))
        .await
        .unwrap();
    for _ in 0..5 {
        let error = handle
            .retry_uncertain(&CommandOptions::new())
            .await
            .unwrap_err();
        assert!(matches!(error, OutboxError::Command(error)
            if error.execution == Execution::Unknown && matches!(error.source.source(), FlowerError::Decode(_))));
        assert_eq!(
            handle.status().await.unwrap().status,
            CommandStatus::Unknown
        );
    }
    // A replayed refusal can omit the position fence after a move.
    handle
        .retry_uncertain(&CommandOptions::new())
        .await
        .unwrap_err();
    assert_eq!(
        handle.status().await.unwrap().status,
        CommandStatus::Rejected
    );
}

#[tokio::test]
async fn native_queries_reject_mutation_receipt_markers() {
    for (status, body) in [
        (
            200,
            json!({"ok": true, "value": "ok", "receipt_recorded": true}),
        ),
        (
            422,
            json!({"ok": false, "code": "wrong_history", "message": "refused",
            "duplicate": true, "revision": 3, "position": 11, "receipt_recorded": true}),
        ),
    ] {
        let mock = MockTransport::scripted([MockReply::json(status, &body)]);
        let error = mock
            .client()
            .query_value("db", "app", "get", &json!({}), &RequestOptions::new())
            .await
            .unwrap_err();
        assert!(matches!(error, FlowerError::Decode(_)));
    }
}

#[tokio::test]
async fn older_peers_can_report_a_replayed_guest_refusal_using_a_reserved_status() {
    for (status, code, origin) in [
        (413, "transaction_too_large", "protocol"),
        (422, "overloaded", "admission"),
    ] {
        let body = json!({
            "ok": false, "code": code, "message": "guest refused", "revision": 7, "position": 0,
            "duplicate": true, "details": "original refusal",
            "problem": {"status": status, "code": code, "message": "guest refused",
                        "origin": origin, "execution": "not_started", "retryable": false}
        });
        let mock = MockTransport::scripted([MockReply::json(status, &body)]);
        let scope = mock.client().database("db").module("app");
        let error = scope
            .execute(&prepare(&scope), &CommandOptions::new())
            .await
            .unwrap_err();
        assert_eq!(error.execution, Execution::Decided);
        assert!(matches!(error.source.source(), FlowerError::Business {
            receipt_recorded: true, details: Some(details), ..
        } if details == "original refusal"));
    }
}

#[tokio::test]
async fn a_not_started_retry_cannot_erase_an_earlier_unknown_outcome() {
    let mock = MockTransport::scripted([MockReply::hang(), MockReply::ok(json!("done"))]);
    let scope = mock.client().database("db").module("app");
    let handle = CommandOutbox::new(Arc::new(MemoryCommandStore::default()))
        .enqueue(&scope, &PUT, &prepare(&scope))
        .await
        .unwrap();
    handle
        .execute(&CommandOptions::new().timeout(Duration::from_millis(5)))
        .await
        .unwrap_err();
    let cancel = CancellationToken::new();
    cancel.cancel();
    let error = handle
        .retry_uncertain(&CommandOptions::new().cancel(cancel))
        .await
        .unwrap_err();
    assert!(
        matches!(error, OutboxError::Command(ref error) if error.execution == Execution::Unknown)
    );
    assert_eq!(
        handle.status().await.unwrap().status,
        CommandStatus::Unknown
    );
    assert_eq!(mock.requests().len(), 1);
    handle
        .retry_uncertain(&CommandOptions::new())
        .await
        .unwrap();
}

#[tokio::test]
async fn expired_history_requires_evidence_and_never_rekeys_or_resubmits_automatically() {
    let mock = MockTransport::scripted([MockReply::failure("epoch_retired", "expired", None)]);
    let scope = mock.client().database("db").module("app");
    let command = prepare(&scope);
    let handle = CommandOutbox::new(Arc::new(MemoryCommandStore::default()))
        .enqueue(&scope, &PUT, &command)
        .await
        .unwrap();
    handle.execute(&CommandOptions::new()).await.unwrap_err();
    assert_eq!(
        handle.status().await.unwrap().status,
        CommandStatus::Unresolved
    );
    assert!(matches!(
        handle.retry_uncertain(&CommandOptions::new()).await,
        Err(OutboxError::Unresolved)
    ));
    let result = CommandResult {
        value: json!("found by business ID"),
        revision: Revision(7),
        position: LogPosition(12),
        duplicate: true,
        request_id: command.request_id().into(),
        read_token: None,
    };
    handle
        .resolve(
            Resolution::Succeeded(Box::new(result)),
            "business lookup invoice/123",
        )
        .await
        .unwrap();
    assert_eq!(
        handle.execute(&CommandOptions::new()).await.unwrap().value,
        "found by business ID"
    );
    assert_eq!(mock.requests().len(), 1);
    assert_eq!(
        handle.status().await.unwrap().evidence.as_deref(),
        Some("business lookup invoice/123")
    );
}

#[tokio::test]
async fn recovery_checks_structural_contracts_and_identity_conflicts_before_sending() {
    let mock = MockTransport::scripted([]);
    let scope = mock.client().database("db").module("app");
    let command = prepare(&scope);
    let outbox = CommandOutbox::new(Arc::new(MemoryCommandStore::default()));
    outbox.enqueue(&scope, &PUT, &command).await.unwrap();
    let changed = MutationOp::<ChangedArgs, String>::new("put");
    assert!(
        outbox
            .resume(&scope, &changed, command.request_id())
            .await
            .is_err()
    );
    let changed_result = MutationOp::<Args, u64>::new("put");
    assert!(
        outbox
            .resume(&scope, &changed_result, command.request_id())
            .await
            .is_err()
    );
    let renamed = MutationOp::<RenamedArgs, String>::new("put");
    outbox
        .resume(&scope, &renamed, command.request_id())
        .await
        .unwrap();
    let mut altered = serde_json::to_value(&command).unwrap();
    altered["args"]["key"] = json!("different work");
    let altered: PreparedCommand<String> = serde_json::from_value(altered).unwrap();
    assert!(matches!(
        outbox.enqueue(&scope, &PUT, &altered).await,
        Err(OutboxError::Store(_))
    ));
    let wrong: PreparedCommand<u64> =
        serde_json::from_value(serde_json::to_value(&command).unwrap()).unwrap();
    assert_eq!(
        scope
            .execute(&wrong, &CommandOptions::new())
            .await
            .unwrap_err()
            .execution,
        Execution::NotStarted
    );
    assert!(mock.requests().is_empty());
}

#[tokio::test]
async fn a_committed_badly_encoded_result_is_persisted_and_never_resent() {
    let mock = MockTransport::scripted([MockReply::ok(json!(42))]);
    let scope = mock.client().database("db").module("app");
    let handle = CommandOutbox::new(Arc::new(MemoryCommandStore::default()))
        .enqueue(&scope, &PUT, &prepare(&scope))
        .await
        .unwrap();
    for _ in 0..2 {
        let error = handle.execute(&CommandOptions::new()).await.unwrap_err();
        assert!(
            matches!(error, OutboxError::Command(ref error) if error.execution == Execution::Decided && matches!(error.source.source(), FlowerError::Decode(_)))
        );
    }
    assert_eq!(
        handle.status().await.unwrap().status,
        CommandStatus::Succeeded
    );
    assert_eq!(mock.requests().len(), 1);
}

#[tokio::test]
async fn concurrent_handles_have_one_delivery_owner() {
    let mock = MockTransport::scripted([MockReply::hang()]);
    let scope = mock.client().database("db").module("app");
    let command = prepare(&scope);
    let outbox = CommandOutbox::new(Arc::new(MemoryCommandStore::default()));
    let first = outbox.enqueue(&scope, &PUT, &command).await.unwrap();
    let second = outbox
        .resume(&scope, &PUT, command.request_id())
        .await
        .unwrap();
    let options = CommandOptions::new().timeout(Duration::from_millis(20));
    let (a, b) = tokio::join!(first.execute(&options), second.execute(&options));
    assert!(a.is_err() && b.is_err());
    assert_eq!(mock.requests().len(), 1);
    assert_eq!(first.status().await.unwrap().attempts, 1);
}

#[tokio::test]
async fn journal_repairs_torn_tails_but_refuses_complete_corruption_and_serializes_instances() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("outbox");
    let mock = MockTransport::scripted([]);
    let scope = mock.client().database("db").module("app");
    let command = prepare(&scope);
    let store = Arc::new(FileCommandStore::open(&path).unwrap());
    let handle = CommandOutbox::new(store.clone())
        .enqueue(&scope, &PUT, &command)
        .await
        .unwrap();
    let valid_len = std::fs::metadata(&path).unwrap().len();
    std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"{torn")
        .unwrap();
    let other = FileCommandStore::open(&path).unwrap();
    assert_eq!(std::fs::metadata(&path).unwrap().len(), valid_len);
    let mut first = handle.status().await.unwrap();
    first.generation = 1;
    first.attempts = 1;
    first.status = CommandStatus::Sending;
    let second = first.clone();
    let (a, b) = tokio::join!(
        store.compare_exchange(0, first),
        other.compare_exchange(0, second)
    );
    assert_ne!(a.unwrap(), b.unwrap());
    let recovered = CommandOutbox::new(Arc::new(other));
    let pending = recovered
        .resume(&scope, &PUT, command.request_id())
        .await
        .unwrap();
    assert!(matches!(
        pending.execute(&CommandOptions::new()).await,
        Err(OutboxError::Busy)
    ));
    let mut bytes = std::fs::read(&path).unwrap();
    let pos = bytes
        .windows(12)
        .position(|window| window == b"\"checksum\":\"")
        .unwrap()
        + 12;
    bytes[pos] = if bytes[pos] == b'0' { b'1' } else { b'0' };
    std::fs::write(&path, &bytes).unwrap();
    assert!(FileCommandStore::open(&path).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
}

#[tokio::test]
async fn causal_sessions_only_observe_tokens_consistent_with_the_mutation_receipt() {
    let reply = |db: &str, revision: u64, position: u64, duplicate: bool| {
        let mut observed = token(db, revision);
        observed.position = LogPosition(position);
        MockReply::json(
            200,
            &json!({
                "ok": true, "value": "done", "revision": 3, "position": 6,
                "duplicate": duplicate, "read_token": observed,
            }),
        )
    };
    let header_only = |revision| {
        MockReply::json(
            200,
            &json!({"ok":true,"value":"done","revision":4,"position":8}),
        )
        .with_header(
            flower_protocol::TOKEN_HEADER,
            &token("db", revision).encode().unwrap(),
        )
    };
    let mock = MockTransport::scripted([
        reply("db", 2, 6, false),
        reply("db", 3, 0, false),
        reply("db", 3, 5, true),
        reply("other", 3, 6, false),
        reply("db", 3, 6, false).with_header(
            flower_protocol::TOKEN_HEADER,
            &token("other", 3).encode().unwrap(),
        ),
        header_only(2),
        reply("db", 3, 0, true),
        header_only(4),
    ]);
    let session = mock.client().causal_session();
    let scope = session.database("db").module("app");
    let command = prepare(&scope);
    for _ in 0..6 {
        let error = scope
            .execute(&command, &CommandOptions::new())
            .await
            .unwrap_err();
        assert_eq!(error.execution, Execution::Unknown);
        assert_eq!(session.token("db").await, None);
    }
    let result = scope
        .execute(&command, &CommandOptions::new())
        .await
        .unwrap();
    assert!(result.duplicate);
    assert_eq!(result.position, LogPosition(6));
    assert_eq!(session.token("db").await.unwrap().position, LogPosition(0));
    scope
        .execute(&prepare(&scope), &CommandOptions::new())
        .await
        .unwrap();
    assert_eq!(session.token("db").await, Some(token("db", 4)));
}

#[tokio::test]
async fn a_missing_session_token_preserves_the_live_outbox_receipt() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.journal");
    let mock = MockTransport::scripted([MockReply::json(
        200,
        &json!({"ok":true,"value":"done","revision":3,"position":6}),
    )]);
    let session = mock.client().causal_session();
    session.observe(token("db", 2)).await.unwrap();
    let scope = session.database("db").module("app");
    let command = prepare(&scope);
    let handle = CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()))
        .enqueue(&scope, &PUT, &command)
        .await
        .unwrap();
    for _ in 0..2 {
        assert!(matches!(
            handle.execute(&CommandOptions::new()).await,
            Err(OutboxError::Command(error)) if error.execution == Execution::Decided
                && matches!(error.source.source(), FlowerError::Unsupported(_))
        ));
        assert_eq!(
            handle.status().await.unwrap().status,
            CommandStatus::Succeeded
        );
        assert_eq!(session.token("db").await, Some(token("db", 2)));
    }
    let scope = mock.client().database("db").module("app");
    let stored = CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()))
        .resume(&scope, &PUT, command.request_id())
        .await
        .unwrap();
    let result = stored.execute(&CommandOptions::new()).await.unwrap();
    assert_eq!(result.value, "done");
    assert_eq!(result.revision, Revision(3));
    assert_eq!(result.position, LogPosition(6));
    assert_eq!(mock.requests().len(), 1);
}

#[tokio::test]
async fn resuming_an_outbox_success_imports_the_receipt_into_the_new_causal_session() {
    let committed = token("db", 3);
    let mock = MockTransport::scripted([
        MockReply::json(
            200,
            &json!({"ok":true,"value":"done","revision":3,"position":6,"read_token":committed}),
        ),
        query_reply("db", 4, "after").with_header(
            flower_protocol::AT_LEAST_HEADER,
            &committed.encode().unwrap(),
        ),
    ]);
    let scope = mock.client().database("db").module("app");
    let command = prepare(&scope);
    let outbox = CommandOutbox::new(Arc::new(MemoryCommandStore::default()));
    outbox
        .enqueue(&scope, &PUT, &command)
        .await
        .unwrap()
        .execute(&CommandOptions::new())
        .await
        .unwrap();

    let session = mock.client().causal_session();
    let scope = session.database("db").module("app");
    let handle = outbox
        .resume(&scope, &PUT, command.request_id())
        .await
        .unwrap();
    handle.execute(&CommandOptions::new()).await.unwrap();
    scope
        .query(&GET, &Args { key: "one".into() })
        .await
        .unwrap();
    let requests = mock.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].header(flower_protocol::AT_LEAST_HEADER),
        Some(committed.encode().unwrap().as_str())
    );
    handle
        .retry_uncertain(&CommandOptions::new())
        .await
        .unwrap();
    assert_eq!(session.token("db").await, Some(token("db", 4)));
    session.reset("db").await;
    let mut other = token("db", 1);
    other.incarnation = Incarnation(10);
    session.observe(other.clone()).await.unwrap();
    assert!(matches!(
        handle.execute(&CommandOptions::new()).await,
        Err(OutboxError::Command(error)) if error.execution == Execution::Decided
            && matches!(error.source.source(), FlowerError::Unsupported(_))
    ));
    assert_eq!(session.token("db").await, Some(other));
    assert_eq!(
        handle.status().await.unwrap().status,
        CommandStatus::Succeeded
    );
    assert_eq!(mock.requests().len(), 2);
}

#[tokio::test]
async fn a_concurrent_resolution_is_observed_before_returning_its_success() {
    let mock = MockTransport::scripted([MockReply::error(502, "gateway", "lost reply")]);
    let session = mock.client().causal_session();
    let scope = session.database("db").module("app");
    let outbox = CommandOutbox::new(Arc::new(TestStore {
        inner: MemoryCommandStore::default(),
        status: CommandStatus::Unknown,
        armed: AtomicBool::new(true),
        yield_after_write: true,
    }));
    let handle = outbox
        .enqueue(&scope, &PUT, &prepare(&scope))
        .await
        .unwrap();
    let options = CommandOptions::new();
    let mut delivery = std::pin::pin!(handle.execute(&options));
    assert!(futures_util::poll!(&mut delivery).is_pending());
    assert_eq!(
        handle.status().await.unwrap().status,
        CommandStatus::Unknown
    );
    let result = CommandResult {
        value: json!("found"),
        revision: Revision(3),
        position: LogPosition(6),
        duplicate: false,
        request_id: handle.request_id().to_owned(),
        read_token: Some(token("db", 3)),
    };
    handle
        .resolve(Resolution::Succeeded(Box::new(result)), "business lookup")
        .await
        .unwrap();
    assert_eq!(delivery.await.unwrap().value, "found");
    assert_eq!(session.token("db").await, Some(token("db", 3)));
    assert_eq!(mock.requests().len(), 1);
}

#[tokio::test]
async fn cached_evidence_without_a_matching_token_cannot_weaken_a_causal_session() {
    for read_token in [None, Some(token("db", 2)), Some(token("other", 3))] {
        let mock = MockTransport::scripted([MockReply::failure("epoch_retired", "expired", None)]);
        let session = mock.client().causal_session();
        let scope = session.database("db").module("app");
        let handle = CommandOutbox::new(Arc::new(MemoryCommandStore::default()))
            .enqueue(&scope, &PUT, &prepare(&scope))
            .await
            .unwrap();
        handle.execute(&CommandOptions::new()).await.unwrap_err();
        let result = CommandResult {
            value: json!("found"),
            revision: Revision(3),
            position: LogPosition(6),
            duplicate: false,
            request_id: handle.request_id().to_owned(),
            read_token,
        };
        handle
            .resolve(Resolution::Succeeded(Box::new(result)), "business lookup")
            .await
            .unwrap();
        assert!(matches!(
            handle.execute(&CommandOptions::new()).await,
            Err(OutboxError::Command(error)) if error.execution == Execution::Decided
        ));
        assert_eq!(session.token("db").await, None);
        assert_eq!(mock.requests().len(), 1);
    }
}

#[tokio::test]
async fn causal_sessions_join_commit_tokens_and_keep_databases_separate() {
    let committed = token("db", 3);
    let write = MockReply::json(
        200,
        &json!({"ok":true,"value":"done","revision":3,"position":6,"read_token":committed}),
    );
    let mock = MockTransport::scripted([
        write,
        query_reply("db", 4, "after").with_header(
            flower_protocol::AT_LEAST_HEADER,
            &token("db", 3).encode().unwrap(),
        ),
        query_reply("other", 1, "separate"),
    ]);
    let session = mock.client().causal_session();
    let scope = session.database("db").module("app");
    scope
        .execute(&prepare(&scope), &CommandOptions::new())
        .await
        .unwrap();
    scope
        .query(&GET, &Args { key: "one".into() })
        .await
        .unwrap();
    session
        .database("other")
        .module("app")
        .query(&GET, &Args { key: "two".into() })
        .await
        .unwrap();
    let requests = mock.requests();
    let bound = ReadToken::decode(
        requests[1]
            .header(flower_protocol::AT_LEAST_HEADER)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(bound, token("db", 3));
    assert!(
        requests[2]
            .header(flower_protocol::AT_LEAST_HEADER)
            .is_none()
    );
    assert_eq!(session.clone().token("db").await, Some(token("db", 4)));
    assert_eq!(session.token("other").await, Some(token("other", 1)));
}

#[tokio::test]
async fn causal_sessions_refuse_missing_bounds_and_incomparable_histories_without_resetting() {
    let mock = MockTransport::scripted([
        MockReply::ok(json!("unsupported")),
        query_reply("db", 2, "too old").with_header(
            flower_protocol::AT_LEAST_HEADER,
            &token("db", 7).encode().unwrap(),
        ),
    ]);
    let session = mock.client().causal_session();
    let scope = session.database("db").module("app");
    assert!(
        scope
            .query(&GET, &Args { key: "one".into() })
            .await
            .is_err()
    );
    session.observe(token("db", 7)).await.unwrap();
    assert!(
        scope
            .query(&GET, &Args { key: "one".into() })
            .await
            .is_err()
    );
    let mut wrong = token("db", 9);
    wrong.incarnation = Incarnation(10);
    assert!(session.observe(wrong.clone()).await.is_err());
    let different = scope
        .prepare_with_identity(
            &PUT,
            &Args { key: "one".into() },
            &RetryIdentity {
                incarnation: 10,
                epoch: 2,
                min_epoch: 1,
                epoch_ms: None,
                initialized: true,
            },
        )
        .unwrap();
    assert_eq!(
        scope
            .execute(&different, &CommandOptions::new())
            .await
            .unwrap_err()
            .execution,
        Execution::NotStarted
    );
    assert_eq!(mock.requests().len(), 2);
    assert_eq!(session.token("db").await, Some(token("db", 7)));
    session.reset("db").await;
    session.observe(wrong.clone()).await.unwrap();
    assert_eq!(session.token("db").await, Some(wrong));
}

async fn until_requests(mock: &MockTransport, count: usize) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while mock.requests().len() < count {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn causal_locking_is_per_database_and_honors_cancellation_and_deadlines() {
    let (reply, stream) = MockReply::event_stream("");
    let mock = MockTransport::scripted([
        reply.with_header(
            flower_protocol::TOKEN_HEADER,
            &token("db", 10).encode().unwrap(),
        ),
        query_reply("other", 1, "independent"),
        query_reply("db", 11, "second").with_header(
            flower_protocol::AT_LEAST_HEADER,
            &token("db", 10).encode().unwrap(),
        ),
    ]);
    let session = mock.client().causal_session();
    let first = session.database("db").module("app");
    let running = tokio::spawn(async move { first.query(&GET, &Args { key: "one".into() }).await });
    until_requests(&mock, 1).await;
    let blocked = session.database("db").module("app");
    let cancel = CancellationToken::new();
    cancel.cancel();
    let error = tokio::time::timeout(
        Duration::from_secs(1),
        blocked
            .query(&GET, &Args { key: "one".into() })
            .options(QueryOptions::new().cancel(cancel)),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(matches!(error.source(), FlowerError::Cancelled));
    let error = tokio::time::timeout(
        Duration::from_secs(1),
        blocked
            .query(&GET, &Args { key: "one".into() })
            .options(QueryOptions::new().deadline(Instant::now() + Duration::from_millis(5))),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert!(error.source().is_timeout());
    session
        .database("other")
        .module("app")
        .query(&GET, &Args { key: "two".into() })
        .await
        .unwrap();
    assert_eq!(mock.requests().len(), 2);
    assert!(stream.push(r#"{"ok":true,"value":"first"}"#));
    drop(stream);
    running.await.unwrap().unwrap();
    blocked
        .query(&GET, &Args { key: "one".into() })
        .await
        .unwrap();
    assert_eq!(
        ReadToken::decode(
            mock.requests()[2]
                .header(flower_protocol::AT_LEAST_HEADER)
                .unwrap()
        )
        .unwrap(),
        token("db", 10)
    );
}

#[tokio::test]
async fn negotiation_reports_missing_capabilities_unknown_extensions_and_unsupported_versions() {
    use flower_client::protocol::{Capability, NegotiationError, ProtocolRequirements};
    let mock = MockTransport::scripted([
        MockReply::json(
            200,
            &json!({"version":1,"capabilities":["read_tokens","future_extension"]}),
        ),
        MockReply::json(
            200,
            &json!({"version":2,"capabilities":["read_tokens","scoped_commands"]}),
        ),
    ]);
    let client = mock.client();
    let requirements =
        ProtocolRequirements::requiring([Capability::ReadTokens, Capability::ScopedCommands]);
    let error = client
        .negotiate(&requirements, &RequestOptions::new())
        .await
        .unwrap_err();
    let NegotiationError::Incompatible(report) = error else {
        panic!("expected compatibility report");
    };
    assert_eq!(report.missing, vec![Capability::ScopedCommands]);
    assert_eq!(report.unknown, vec!["future_extension"]);
    let info = client
        .inspect_protocol(&RequestOptions::new())
        .await
        .unwrap();
    let permissive = ProtocolRequirements {
        versions: 0..=9,
        ..requirements
    };
    assert!(!info.compatibility(&permissive).compatible);
    assert_eq!(info.compatibility(&permissive).implemented_version, 1);
}

#[test]
fn legacy_command_options_refuse_query_constraints() {
    assert!(CommandOptions::try_from(RequestOptions::new().at_least(token("db", 7))).is_err());
    assert!(CommandOptions::try_from(RequestOptions::new().max_staleness(Duration::ZERO)).is_err());
}

#[test]
fn explicit_snapshot_migration_preserves_the_entire_original_intent() {
    let mock = MockTransport::scripted([]);
    let scope = mock.client().database("db").module("app");
    let command = prepare(&scope).expected_revision(Revision(7));
    let mut legacy = serde_json::to_value(&command).unwrap();
    legacy.as_object_mut().unwrap().remove("contract");
    legacy["version"] = json!(1);
    let bytes = serde_json::to_vec(&legacy).unwrap();
    assert!(scope.restore(&PUT, &bytes).is_err());
    let migrated = serde_json::to_value(scope.migrate_legacy(&PUT, &bytes).unwrap()).unwrap();
    for field in [
        "database",
        "module",
        "method",
        "args",
        "request_id",
        "expected_revision",
    ] {
        assert_eq!(migrated[field], legacy[field]);
    }
    assert_eq!(migrated["version"], 2);
    assert_eq!(
        migrated["contract"],
        serde_json::to_value(command.contract()).unwrap()
    );
    assert!(mock.requests().is_empty());
}

#[tokio::test]
async fn entity_outbox_preserves_the_guard_and_requires_a_replayed_decision_after_loss() {
    for replay in [true, false] {
        let mock = MockTransport::scripted([
            MockReply::hang(),
            MockReply::json(
                422,
                &json!({
                    "ok": false, "code": "stale_entity", "message": "Entity changed",
                    "duplicate": replay, "receipt_recorded": true
                }),
            ),
        ]);
        let scope = mock.client().database("parcels").module("depot");
        let version = flower_sdk::EntityVersion("opaque-token".into());
        let command = prepare(&scope).if_entity_unchanged(version.clone());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("commands");
        let outbox = CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
        let handle = outbox.enqueue(&scope, &PUT, &command).await.unwrap();
        let altered = command
            .clone()
            .if_entity_unchanged(flower_sdk::EntityVersion("other".into()));
        assert!(outbox.enqueue(&scope, &PUT, &altered).await.is_err());
        let _ = handle
            .execute(&CommandOptions::new().timeout(Duration::from_millis(5)))
            .await
            .unwrap_err();
        drop(handle);
        drop(outbox);
        let reopened = CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
        let handle = reopened
            .resume(&scope, &PUT, command.request_id())
            .await
            .unwrap();
        let error = handle
            .retry_uncertain(&CommandOptions::new())
            .await
            .unwrap_err();
        if replay {
            assert!(
                matches!(error, OutboxError::Command(ref error) if matches!(error.source.source(),FlowerError::EntityConflict{receipt_recorded:true}))
            );
            assert_eq!(
                handle.status().await.unwrap().status,
                CommandStatus::Rejected
            );
        } else {
            assert!(
                matches!(error, OutboxError::Command(ref error) if error.execution == Execution::Unknown)
            );
            assert_eq!(
                handle.status().await.unwrap().status,
                CommandStatus::Unresolved
            );
        }
        let requests = mock.requests();
        assert_eq!(requests.len(), 2);
        for request in &requests {
            assert_eq!(request.path, "/v1/mutate-entity");
            assert_eq!(request.json()["expected_entity_version"], version.0);
            assert_eq!(request.json()["idempotency_key"], command.request_id());
        }
    }
}

#[tokio::test]
async fn a_guarded_internal_retry_preserves_uncertainty_and_the_admission_code() {
    let mut cases = vec![(
        "identity_conflict",
        MockReply::error(400, "identity_conflict", "different command"),
    )];
    // The shared retry loop also handles gateway backpressure. A
    // later admission refusal cannot establish what the lost delivery did.
    for status in [429, 502, 503, 504] {
        let code = "paused";
        let body = json!({"ok":false,"code":code,"message":"Paused","problem":{
            "status":status,"code":code,"message":"Paused","origin":"admission",
            "execution":"not_started","retryable":false
        }});
        cases.push((code, MockReply::json(status, &body)));
    }
    for (code, reply) in cases {
        let mock = MockTransport::scripted([MockReply::hang(), reply]);
        let client = mock.client();
        let options = MutationOptions::new()
            .request_id("immutable")
            .expected_entity_version(EntityVersion("opaque".into()))
            .retry(
                RetryPolicy::default()
                    .attempts(2)
                    .delays(Duration::ZERO, Duration::ZERO),
            )
            .timeout(Duration::from_millis(10));
        let err = client
            .mutate_value("db", "app", "put", &json!({}), &options)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Some(code));
        assert_eq!(err.execution(), Execution::Unknown);
        assert_eq!(mock.requests().len(), 2);
    }
}

#[tokio::test]
async fn guarded_recovery_distinguishes_fresh_reserved_guest_refusals_from_replay_and_admission() {
    for (recorded, duplicate, expected) in [
        (true, false, "outcome_unavailable"),
        (true, true, "epoch_retired"),
        (false, false, "epoch_retired"),
    ] {
        let reply = json!({
            "ok": false, "code":"epoch_retired", "message":"Refused",
            "receipt_recorded": recorded, "duplicate": duplicate,
            "revision": 3, "position": if recorded { 9 } else { 0 }
        });
        let mock = MockTransport::scripted([MockReply::hang(), MockReply::json(422, &reply)]);
        let scope = mock.client().database("parcels").module("depot");
        let command = prepare(&scope).if_entity_unchanged(EntityVersion("opaque".into()));
        let outbox = CommandOutbox::new(Arc::new(MemoryCommandStore::default()));
        let handle = outbox.enqueue(&scope, &PUT, &command).await.unwrap();
        handle
            .execute(&CommandOptions::new().timeout(Duration::from_millis(5)))
            .await
            .unwrap_err();
        handle
            .retry_uncertain(&CommandOptions::new())
            .await
            .unwrap_err();
        let row = handle.status().await.unwrap();
        assert_eq!(
            row.status,
            if duplicate {
                CommandStatus::Rejected
            } else {
                CommandStatus::Unresolved
            }
        );
        assert_eq!(row.failure.unwrap().source.code(), Some(expected));
    }
}

#[tokio::test]
async fn guarded_conflict_rejects_contradictory_or_unredacted_decorated_envelopes() {
    let problem = json!({"status":422,"code":"stale_entity","message":"Changed","origin":"application","execution":"decided","retryable":false});
    let valid = json!({"ok":false,"code":"stale_entity","message":"Changed","duplicate":true,"receipt_recorded":true, "problem":problem});
    let mut cases = vec![(true, valid.clone())];
    for key in ["value", "position", "details"] {
        let mut reply = valid.clone();
        reply[key] = json!(null);
        cases.push((false, reply));
    }
    for (key, value) in [
        ("status", json!(403)),
        ("code", json!("other")),
        ("message", json!("other")),
        ("origin", json!("authorization")),
        ("execution", json!("unknown")),
        ("details", json!(null)),
        ("details", json!({"parcel":"A"})),
        ("extra_field", json!("other")),
        ("retryable", json!(true)),
    ] {
        let mut reply = valid.clone();
        reply["problem"][key] = value;
        cases.push((false, reply.clone()));
        reply["duplicate"] = json!(false);
        reply["receipt_recorded"] = json!(false);
        cases.push((false, reply));
    }
    for (is_valid, reply) in cases {
        let mock = MockTransport::scripted([MockReply::json(422, &reply)]);
        let error = mock
            .client()
            .mutate_value(
                "db",
                "app",
                "save",
                &json!({}),
                &MutationOptions::new().expected_entity_version(EntityVersion("opaque".into())),
            )
            .await
            .unwrap_err();
        if is_valid {
            assert!(matches!(
                error,
                FlowerError::EntityConflict {
                    receipt_recorded: true
                }
            ));
        } else {
            assert!(matches!(error, FlowerError::Decode(_)), "{error:?}");
        }
    }
}

#[tokio::test]
async fn application_managed_replay_preserves_access_denial_and_original_uncertainty() {
    let mock = MockTransport::scripted([
        MockReply::error(403, "ACCESS_DENIED", "Access denied"),
        MockReply::json(
            422,
            &json!({"ok":false, "code":"stale_entity", "message":"Changed", "receipt_recorded":true}),
        ),
        MockReply::error(400, "identity_conflict", "Another command"),
    ]);
    let scope = mock.client().database("parcels").module("depot");
    let stored =
        serde_json::to_vec(&prepare(&scope).if_entity_unchanged(EntityVersion("opaque".into())))
            .unwrap();
    let command = scope.restore(&PUT, &stored).unwrap();
    let denied = scope
        .retry_uncertain(&command, &CommandOptions::new())
        .await
        .unwrap_err();
    assert!(denied.source.source().is_auth());
    assert_eq!(denied.execution, Execution::Unknown);
    let stale = scope
        .retry_uncertain(&command, &CommandOptions::new())
        .await
        .unwrap_err();
    assert!(matches!(
        stale.source.source(),
        FlowerError::UnconfirmedEntitySave
    ));
    let outbox = CommandOutbox::new(Arc::new(MemoryCommandStore::default()));
    let handle = outbox.enqueue(&scope, &PUT, &command).await.unwrap();
    assert_eq!(
        handle.status().await.unwrap().status,
        CommandStatus::Unknown
    );
    handle
        .retry_uncertain(&CommandOptions::new())
        .await
        .unwrap_err();
    let row = handle.status().await.unwrap();
    assert_eq!(row.status, CommandStatus::Unresolved);
    assert_eq!(
        row.failure.unwrap().source.code(),
        Some("identity_conflict")
    );
}

#[tokio::test]
async fn guarded_outbox_merges_external_delivery_and_keeps_a_proven_decision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.journal");
    let mock = MockTransport::scripted([
        MockReply::hang(),
        MockReply::json(
            200,
            &json!({"ok":true,"value":"saved","revision":4,"position":9,"duplicate":true}),
        ),
    ]);
    let scope = mock.client().database("parcels").module("depot");
    let cmd = prepare(&scope).if_entity_unchanged(EntityVersion("draft".into()));
    let options = CommandOptions::new();
    let outbox = CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
    let pending = outbox.enqueue(&scope, &PUT, &cmd).await.unwrap();
    assert_eq!(
        pending.status().await.unwrap().status,
        CommandStatus::Pending
    );
    let mut send = Box::pin(scope.execute(&cmd, &options));
    assert!(futures_util::poll!(&mut send).is_pending());
    assert_eq!(mock.requests().len(), 1);
    let other = CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
    let (a, b) = tokio::join!(
        outbox.enqueue(&scope, &PUT, &cmd),
        other.enqueue(&scope, &PUT, &cmd)
    );
    for handle in [a.unwrap(), b.unwrap()] {
        let row = handle.status().await.unwrap();
        assert_eq!(
            (row.status, row.generation, row.attempts),
            (CommandStatus::Unknown, 1, 0)
        );
    }
    drop(send);
    drop(pending);
    drop(outbox);

    // Import into a new journal when the source bytes carry no delivery state.
    let recovered = scope
        .restore(&PUT, &serde_json::to_vec(&cmd).unwrap())
        .unwrap();
    let clean = CommandOutbox::new(Arc::new(MemoryCommandStore::default()));
    let imported = clean.enqueue(&scope, &PUT, &recovered).await.unwrap();
    let row = imported.status().await.unwrap();
    assert_eq!(
        (row.status, row.generation, row.attempts),
        (CommandStatus::Unknown, 0, 0)
    );
    assert!(
        matches!(imported.execute(&options).await, Err(OutboxError::Command(e)) if e.execution == Execution::Unknown)
    );

    let resumed = other.resume(&scope, &PUT, cmd.request_id()).await.unwrap();
    assert!(resumed.retry_uncertain(&options).await.unwrap().duplicate);
    let done = other.enqueue(&scope, &PUT, &recovered).await.unwrap();
    let row = done.status().await.unwrap();
    assert_eq!(
        (row.status, row.generation, row.attempts),
        (CommandStatus::Succeeded, 3, 1)
    );
    imported
        .resolve(
            Resolution::Succeeded(Box::new(row.outcome.unwrap())),
            "duplicate receipt from the original journal",
        )
        .await
        .unwrap();
    assert_eq!(imported.status().await.unwrap().attempts, 0);
    assert_eq!(imported.execute(&options).await.unwrap().value, "saved");
    assert_eq!(mock.requests().len(), 2);
    assert!(
        mock.requests()
            .iter()
            .all(|request| request.json()["idempotency_key"] == cmd.request_id())
    );
}

#[tokio::test]
async fn incompatible_guard_pair_is_refused_before_persistence_or_transport() {
    let mock = MockTransport::scripted([]);
    let client = mock.client();
    let version = EntityVersion("opaque".into());
    let opts = MutationOptions::new()
        .expected_revision(3)
        .expected_entity_version(version.clone());
    let err = client
        .mutate_value("db", "app", "save", &json!({}), &opts)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some("incompatible_preconditions"));
    assert_eq!(err.execution(), Execution::NotStarted);
    let scope = client.database("db").module("app");
    let command = prepare(&scope)
        .expected_revision(Revision(3))
        .if_entity_unchanged(version);
    let outbox = CommandOutbox::new(Arc::new(MemoryCommandStore::default()));
    assert!(
        matches!(outbox.enqueue(&scope,&PUT,&command).await,Err(OutboxError::Command(error)) if error.source.source().code()==Some("incompatible_preconditions"))
    );
    assert!(outbox.records().await.unwrap().is_empty());
    assert!(mock.requests().is_empty());
}

#[tokio::test]
async fn historical_outbox_with_two_guards_keeps_an_abandoned_claim_uncertain() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("previous.journal");
    let mock = MockTransport::scripted([]);
    let scope = mock.client().database("parcels").module("depot");
    for (status, attempts, execution) in [
        ("pending", 0, Execution::NotStarted),
        ("sending", 1, Execution::Unknown),
    ] {
        let command = prepare(&scope)
            .expected_revision(Revision(3))
            .if_entity_unchanged(EntityVersion("draft".into()));
        // This was an accepted immutable command in an earlier development build.
        let row: CommandRecord = serde_json::from_value(json!({
            "version":1,"generation":0,"attempts":attempts,"command":command,
            "status":status,"outcome":null,"failure":null,"evidence":null,
        }))
        .unwrap();
        FileCommandStore::open(&path)
            .unwrap()
            .insert(row)
            .await
            .unwrap();
        let reopened = CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
        assert!(matches!(
            reopened.resume(&scope, &PUT, command.request_id()).await,
            Err(OutboxError::Command(error))
                if error.execution == execution && error.source.source().code() == Some("incompatible_preconditions")
        ));
        let copy = serde_json::from_slice(&serde_json::to_vec(&command).unwrap()).unwrap();
        assert!(matches!(
            reopened.enqueue(&scope, &PUT, &copy).await,
            Err(OutboxError::Command(error)) if error.execution == Execution::Unknown
        ));
    }
    assert!(mock.requests().is_empty());
}

#[tokio::test]
async fn cloned_guarded_commands_preserve_an_abandoned_send_and_independent_restores() {
    let refusal =
        json!({"ok":false,"code":"stale_entity","message":"Changed","receipt_recorded":true});
    let mock = MockTransport::scripted([
        MockReply::hang(),
        MockReply::json(422, &refusal),
        MockReply::json(422, &refusal),
        MockReply::json(422, &refusal),
        MockReply::json(
            422,
            &json!({"duplicate":true,"ok":false,"code":"stale_entity","message":"Changed","receipt_recorded":true}),
        ),
    ]);
    let scope = mock.client().database("parcels").module("depot");
    let prepared = prepare(&scope);
    let command = prepared
        .clone()
        .if_entity_unchanged(EntityVersion("opaque".into()));
    let bytes = serde_json::to_vec(&command).unwrap();
    let clone = prepared.if_entity_unchanged(EntityVersion("opaque".into()));
    let options = CommandOptions::new();
    let mut abandoned = Box::pin(scope.execute(&command, &options));
    assert!(futures_util::poll!(&mut abandoned).is_pending());
    assert_eq!(mock.requests().len(), 1);
    let mut overlapping = Box::pin(scope.execute(&clone, &options));
    assert!(futures_util::poll!(&mut overlapping).is_pending());
    assert_eq!(mock.requests().len(), 1);
    drop(abandoned);
    assert_eq!(overlapping.await.unwrap_err().execution, Execution::Unknown);
    assert_eq!(serde_json::to_vec(&command).unwrap(), bytes);
    for independent in [
        scope.restore(&PUT, &bytes).unwrap(),
        serde_json::from_slice(&bytes).unwrap(),
    ] {
        let err = scope.execute(&independent, &options).await.unwrap_err();
        assert!(matches!(
            err.source.source(),
            FlowerError::UnconfirmedEntitySave
        ));
        assert_eq!(err.execution, Execution::Unknown);
    }
    let proven = scope.execute(&command, &options).await.unwrap_err();
    assert!(matches!(
        proven.source.source(),
        FlowerError::EntityConflict {
            receipt_recorded: true
        }
    ));
    assert_eq!(proven.execution, Execution::Decided);
    assert!(
        mock.requests()
            .iter()
            .all(|request| request.json()["idempotency_key"] == command.request_id())
    );
}

#[tokio::test]
async fn journal_ownership_keeps_direct_and_independent_queue_submissions_conservative() {
    let stale =
        json!({"ok":false,"code":"stale_entity","message":"Changed","receipt_recorded":true});
    let mock =
        MockTransport::scripted([MockReply::json(422, &stale), MockReply::json(422, &stale)]);
    let scope = mock.client().database("parcels").module("depot");
    let command = prepare(&scope).if_entity_unchanged(EntityVersion("draft".into()));
    let a = CommandOutbox::new(Arc::new(MemoryCommandStore::default()));
    let b = CommandOutbox::new(Arc::new(MemoryCommandStore::default()));
    let first = a.enqueue(&scope, &PUT, &command).await.unwrap();
    assert_eq!(
        a.enqueue(&scope, &PUT, &command)
            .await
            .unwrap()
            .status()
            .await
            .unwrap()
            .status,
        CommandStatus::Pending
    );
    // The durable owner still has positive evidence that its claim is the first.
    assert!(
        matches!(first.execute(&CommandOptions::new()).await, Err(OutboxError::Command(e)) if e.execution == Execution::Decided)
    );
    let error = scope
        .execute(&command, &CommandOptions::new())
        .await
        .unwrap_err();
    assert_eq!(error.execution, Execution::Unknown);
    assert!(matches!(
        error.source.source(),
        FlowerError::UnconfirmedEntitySave
    ));

    let another = prepare(&scope).if_entity_unchanged(EntityVersion("draft".into()));
    a.enqueue(&scope, &PUT, &another).await.unwrap();
    let imported = b.enqueue(&scope, &PUT, &another).await.unwrap();
    assert_eq!(
        imported.status().await.unwrap().status,
        CommandStatus::Unknown
    );
    let merged = a.enqueue(&scope, &PUT, &another).await.unwrap();
    assert_eq!(
        merged.status().await.unwrap().status,
        CommandStatus::Unknown
    );
    assert_eq!(mock.requests().len(), 2);
}

#[tokio::test]
async fn a_cancelled_first_guarded_send_does_not_make_the_next_delivery_ambiguous() {
    let refusal =
        json!({"ok":false,"code":"stale_entity","message":"Changed","receipt_recorded":true});
    let mock = MockTransport::scripted([MockReply::json(422, &refusal)]);
    let scope = mock.client().database("parcels").module("depot");
    let cmd = prepare(&scope).if_entity_unchanged(EntityVersion("opaque".into()));
    let cancel = CancellationToken::new();
    cancel.cancel();
    let err = scope
        .execute(&cmd, &CommandOptions::new().cancel(cancel))
        .await
        .unwrap_err();
    assert_eq!(err.execution, Execution::NotStarted);
    assert!(mock.requests().is_empty());
    let err = scope
        .execute(&cmd, &CommandOptions::new())
        .await
        .unwrap_err();
    assert_eq!(err.execution, Execution::Decided);
    assert!(matches!(
        err.source.source(),
        FlowerError::EntityConflict {
            receipt_recorded: true
        }
    ));
}

#[tokio::test]
async fn guarded_receipts_require_the_requested_database_and_consistent_coordinates() {
    let success = json!({"ok":true,"value":"saved","revision":3,"position":6});
    let duplicate = json!({"ok":true,"value":"saved","revision":3,"position":0,"duplicate":true});
    let failure = json!({"ok":false,"code":"REFUSED","message":"Refused","revision":3,"position":6,"duplicate":true});
    let token_header = flower_protocol::TOKEN_HEADER;
    let valid = token("db", 3);
    let mut wrong_position = valid.clone();
    wrong_position.position = LogPosition(7);
    let replies = vec![
        (
            false,
            MockReply::json(
                200,
                &json!({"ok":true,"value":"saved","revision":3,"position":0}),
            ),
        ),
        (
            false,
            MockReply::json(200, &success)
                .with_header(token_header, &token("other", 3).encode().unwrap()),
        ),
        (
            false,
            MockReply::json(200, &success)
                .with_header(token_header, &token("db", 4).encode().unwrap()),
        ),
        (
            false,
            MockReply::json(200, &success)
                .with_header(token_header, &wrong_position.encode().unwrap()),
        ),
        (false, MockReply::json(422, &failure)),
        (
            true,
            MockReply::json(200, &success).with_header(token_header, &valid.encode().unwrap()),
        ),
        (true, MockReply::json(200, &duplicate)),
    ];
    for (ok, reply) in replies {
        let mock = MockTransport::scripted([reply]);
        let scope = mock.client().database("db").module("app");
        let command = prepare(&scope).if_entity_unchanged(EntityVersion("opaque".into()));
        let result = scope
            .retry_uncertain(&command, &CommandOptions::new())
            .await;
        if ok {
            assert_eq!(result.unwrap().value, "saved");
        } else {
            let error = result.unwrap_err();
            assert!(matches!(error.source.source(), FlowerError::Decode(_)));
            assert_eq!(error.execution, Execution::Unknown);
        }
    }
}

#[tokio::test]
async fn outbox_keeps_an_unrecorded_fresh_guarded_refusal_separate_from_a_receipt() {
    let mock = MockTransport::scripted([MockReply::json(
        422,
        &json!({
            "ok":false,"code":"DECLINED","message":"Declined","revision":3,"position":6,
        }),
    )]);
    let scope = mock.client().database("db").module("app");
    let cmd = prepare(&scope).if_entity_unchanged(EntityVersion("opaque".into()));
    let outbox = CommandOutbox::new(Arc::new(MemoryCommandStore::default()));
    let handle = outbox.enqueue(&scope, &PUT, &cmd).await.unwrap();
    handle.execute(&CommandOptions::new()).await.unwrap_err();
    assert_eq!(
        handle.status().await.unwrap().status,
        CommandStatus::Unresolved
    );
    assert!(matches!(
        handle.retry_uncertain(&CommandOptions::new()).await,
        Err(OutboxError::Unresolved)
    ));
    assert_eq!(mock.requests().len(), 1);
}

#[tokio::test]
async fn transient_admission_does_not_close_recovery_of_a_guarded_receipt() {
    let code = "queue_purging";
    let mock = MockTransport::scripted([
        MockReply::hang(),
        MockReply::json(
            422,
            &json!({"ok":false, "code":code, "message":"Purging", "revision":3, "position":0, "problem":{
                "status":422, "origin":"host", "code":code, "message":"Purging", "execution":"not_started", "retryable":true,
            }}),
        ),
        MockReply::json(
            200,
            &json!({"ok":true,"value":"saved","revision":3,"position":6,"duplicate":true}),
        ),
    ]);
    let scope = mock.client().database("db").module("app");
    let cmd = prepare(&scope).if_entity_unchanged(EntityVersion("opaque".into()));
    let outbox = CommandOutbox::new(Arc::new(MemoryCommandStore::default()));
    let handle = outbox.enqueue(&scope, &PUT, &cmd).await.unwrap();
    handle
        .execute(&CommandOptions::new().timeout(Duration::from_millis(5)))
        .await
        .unwrap_err();
    handle
        .retry_uncertain(&CommandOptions::new())
        .await
        .unwrap_err();
    let pending = handle.status().await.unwrap();
    assert_eq!(pending.status, CommandStatus::Unknown);
    let failure = pending.failure.unwrap();
    assert_eq!(failure.execution, Execution::Unknown);
    assert_eq!(failure.source.code(), Some(code));
    assert!(failure.source.is_transient());
    let saved = handle
        .retry_uncertain(&CommandOptions::new())
        .await
        .unwrap();
    assert_eq!(saved.value, "saved");
    assert!(saved.duplicate);
    assert_eq!(mock.requests().len(), 3);
    assert!(
        mock.requests()
            .iter()
            .all(|request| request.json()["idempotency_key"] == cmd.request_id())
    );
}
