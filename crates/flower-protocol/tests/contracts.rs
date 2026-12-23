use flower_protocol::*;

#[test]
fn numbers_and_literal_fields_stay_distinct_even_with_arbitrary_precision() {
    let bytes = br#"[
        2.5, 1e-4, -0, 18446744073709551615,
        {"$serde_json::private::Number":"2.5"},
        {"\u0024serde_json::private::Number":"2.5"},
        {"$serde_json::private::RawValue":"null"}
    ]"#;
    let tree = json::parse_json(bytes).unwrap();
    assert_eq!(tree[0].as_f64(), Some(2.5));
    assert_eq!(tree[1].as_f64(), Some(1e-4));
    assert!(tree[2].as_f64().unwrap().is_sign_negative());
    assert_eq!(tree[3].as_u64(), Some(u64::MAX));
    assert_eq!(tree[4]["$serde_json::private::Number"], "2.5");
    assert_eq!(tree[5], tree[4]);
    assert_eq!(tree[6]["$serde_json::private::RawValue"], "null");
    assert_eq!(
        json::parse_value(bytes).unwrap(),
        json::from_json(&tree).unwrap()
    );
    assert!(json::parse_value(b"1e999").is_err());
    let envelope = format!(
        r#"{{"ok":true,"value":{}}}"#,
        std::str::from_utf8(bytes).unwrap()
    );
    let decoded: CallEnvelope = serde_json::from_reader(envelope.as_bytes()).unwrap();
    assert_eq!(decoded.value.as_ref(), Some(&tree));
    let decoded: CallEnvelope =
        serde_json::from_value(serde_json::to_value(decoded).unwrap()).unwrap();
    assert_eq!(decoded.value.as_ref(), Some(&tree));
    let wide = r#"{"ok":true,"value":[18446744073709551616,-9223372036854775809]}"#;
    let direct: CallEnvelope = serde_json::from_str(wide).unwrap();
    let buffered: CallEnvelope =
        serde_json::from_value(serde_json::from_str(wide).unwrap()).unwrap();
    assert_eq!(direct.value, buffered.value);
}

#[test]
fn canonical_numbers_round_trip_through_stored_and_wire_json() {
    // The first two values are adjacent f64s. The SDK renders f64::MAX
    // as a 309-digit integer.
    for number in [1.0000000000000007, 1.0000000000000009, f64::MAX] {
        let value = flower_sdk::Value::Number(number);
        let text = value.canonical_json().unwrap();
        assert_eq!(json::parse_value(text.as_bytes()).unwrap(), value);
        assert_eq!(
            json::parse_json(text.as_bytes()).unwrap().as_f64(),
            Some(number)
        );
    }
}

#[test]
fn requests_decode_numbers_and_literal_keys_before_any_buffering() {
    use request::{MutationRequest, QueryRequest, TransactionRequest, WatchRequest};

    let data = r#"[2.5,1e-4,{"$serde_json::private::Number":"1.0"},{"$serde_json::private::RawValue":"null"}]"#;
    let call = format!(
        r#""db":"d","module":"m","name":"n","args":{data},"credentials":{data},"principal":{{"subject":"s","claims":{data}}}"#
    );
    let text = format!(r#"{{{call},"expected_revision":7,"deltas":true}}"#);
    let query: QueryRequest = serde_json::from_str(&text).unwrap();
    let mutation: MutationRequest = serde_json::from_str(&text).unwrap();
    let watch: WatchRequest = serde_json::from_str(&text).unwrap();
    let stored: MutationRequest =
        serde_json::from_value(serde_json::to_value(&mutation).unwrap()).unwrap();
    assert_eq!(mutation.expected_revision, Some(7));
    assert!(watch.deltas);
    let expected = json::parse_json(data.as_bytes()).unwrap();
    for request in [query, mutation.call, watch.call, stored.call] {
        assert_eq!(request.args, expected);
        assert_eq!(request.credentials.as_ref(), Some(&expected));
        assert_eq!(request.principal.unwrap().claims.as_ref(), Some(&expected));
    }
    let duplicate = format!(r#"{{{call},"args":null}}"#);
    assert!(serde_json::from_str::<MutationRequest>(&duplicate).is_err());
    assert!(serde_json::from_str::<WatchRequest>(&duplicate).is_err());
    let page = format!(r#"{{{call},"mode":"numbered","page_size":25,"page":2,"deltas":true}}"#);
    let page: request::PageRequest = serde_json::from_str(&page).unwrap();
    assert!(page.deltas);
    assert_eq!(page.fields.page, Some(2));
    assert_eq!(page.call.args, expected);
    assert_eq!(page.call.credentials.as_ref(), Some(&expected));
    assert_eq!(
        page.call.principal.unwrap().claims.as_ref(),
        Some(&expected)
    );
    let txn = format!(
        r#"{{"steps":[{{"db":"d","module":"m","method":"n","args":{data}}}],"credentials":{data}}}"#
    );
    let txn: TransactionRequest = serde_json::from_str(&txn).unwrap();
    assert_eq!(txn.steps[0].args, expected);
    assert_eq!(txn.credentials.as_ref(), Some(&expected));
}

#[test]
fn omitted_and_null_options_keep_their_request_defaults() {
    let call = r#"{"db":"d","module":"m","name":"n","args":null,"credentials":null,"principal":{"subject":"s","claims":null}}"#;
    let watch: request::WatchRequest = serde_json::from_str(call).unwrap();
    assert!(!watch.deltas);
    assert!(watch.call.args.is_null());
    assert!(watch.call.credentials.is_none());
    assert!(watch.call.principal.unwrap().claims.is_none());
    let mutation: request::MutationRequest = serde_json::from_str(call).unwrap();
    assert!(mutation.expected_revision.is_none() && mutation.idempotency_key.is_none());
}

#[test]
fn tokens_preserve_full_width_counters_and_reject_other_versions() {
    let mut token = ReadToken {
        version: VERSION,
        database: "db".into(),
        group: "root".into(),
        incarnation: Incarnation(u64::MAX),
        revision: Revision(u64::MAX),
        position: LogPosition(u64::MAX),
    };
    assert_eq!(ReadToken::decode(&token.encode().unwrap()).unwrap(), token);
    assert_eq!(
        serde_json::to_value(&token).unwrap()["revision"],
        u64::MAX.to_string()
    );
    token.version += 1;
    assert!(token.encode().is_err());
    assert!(serde_json::from_str::<Revision>("\"01\"").is_err());
}

#[test]
fn missing_values_do_not_become_null_or_successful_writes() {
    let missing: CallEnvelope = serde_json::from_str(r#"{"ok":true}"#).unwrap();
    assert!(missing.validate(false).is_err());
    let null: CallEnvelope = serde_json::from_str(r#"{"ok":true,"value":null}"#).unwrap();
    assert!(null.validate(false).is_ok());
    assert!(null.validate(true).is_err());
    assert!(serde_json::from_str::<CallEnvelope>(r#"{"value":1}"#).is_err());
}

#[test]
fn sync_coverage_is_checked_even_for_empty_batches() {
    let mut batch: SyncBatch<serde_json::Value> = SyncBatch {
        version: STATE_MACHINE_VERSION,
        since: 4,
        current: 7,
        entries: vec![],
        snapshot: None,
        incarnation: 9,
    };
    assert!(batch.validate(4).is_ok());
    assert!(batch.validate(3).is_err());
    batch.entries.push(SyncEntry {
        index: 8,
        write: serde_json::Value::Null,
    });
    assert!(batch.validate(4).is_err());
    batch.entries.clear();
    for version in [0, 1, 2, 26, SYNC_VERSION + 1] {
        batch.version = version;
        assert!(batch.validate(4).is_err());
    }
}

#[test]
fn retry_advice_and_execution_certainty_are_independent() {
    let proxy = Problem::from_body(422, b"proxy could not decode upstream", None);
    assert_eq!(proxy.origin, Origin::Host);
    assert_eq!(proxy.execution, Execution::Unknown);
    assert!(unresolved_outcome("receipt_released"));
    assert!(unresolved_outcome("identity_conflict"));
    assert!(unresolved_outcome("retry_session_closed"));
    assert!(unresolved_outcome("retry_session_forbidden"));
    assert!(!unresolved_outcome("OUT_OF_STOCK"));
    let uncertain = Problem::from_body(
        503,
        br#"{"ok":false,"code":"forward_failed","message":"lost reply"}"#,
        None,
    );
    assert!(uncertain.retryable);
    assert_eq!(uncertain.execution, Execution::Unknown);
    let rejected = Problem::from_body(
        503,
        br#"{"ok":false,"code":"overloaded","message":"full"}"#,
        Some(1200),
    );
    assert!(rejected.retryable);
    assert_eq!(rejected.execution, Execution::NotStarted);
    assert_eq!(rejected.retry_after_ms, Some(1200));
    let business = Problem::from_body(
        422,
        br#"{"ok":false,"code":"overloaded","message":"route full","problem":{"code":"overloaded","message":"route full","status":422,"origin":"application","execution":"decided","retryable":false}}"#,
        None,
    );
    assert_eq!(business.origin, Origin::Application);
    assert_eq!(business.execution, Execution::Decided);
    assert!(!business.retryable);
}

#[test]
fn sql_page_requests_separate_size_number_and_sequential_position() {
    use flower_protocol::pagination::{MAX_CURSOR_BYTES, PageFields};
    let check = |json| {
        serde_json::from_value::<PageFields>(json)
            .ok()
            .is_some_and(|fields| fields.validate().is_ok())
    };
    for mode in ["moving", "export"] {
        assert!(check(
            serde_json::json!({"mode":mode,"page_size":256,"cursor":"a"})
        ));
        assert!(!check(
            serde_json::json!({"mode":mode,"page":1,"page_size":10})
        ));
        assert!(!check(
            serde_json::json!({"mode":mode,"page_size":1,"cursor":"a".repeat(MAX_CURSOR_BYTES+1)})
        ));
    }
    for number in [1u64, 9, (1u64 << 53) - 1] {
        assert!(check(
            serde_json::json!({"mode":"numbered","page_size":25,"page":number})
        ));
    }
    for (size, number) in [(0u32, 1u64), (257, 1), (25, 0), (1, 1u64 << 53)] {
        assert!(!check(
            serde_json::json!({"mode":"numbered","page_size":size,"page":number})
        ));
    }
    assert!(!check(
        serde_json::json!({"mode":"numbered","page_size":25,"page":1,"cursor":"a"})
    ));
}
