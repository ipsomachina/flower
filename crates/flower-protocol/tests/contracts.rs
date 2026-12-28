use flower_protocol::*;

#[test]
fn stored_and_wire_json_accept_the_full_guest_depth() {
    use flower_sdk::{Value, value::MAX_VALUE_DEPTH};

    let value = (0..MAX_VALUE_DEPTH).fold(Value::Null, |v, _| Value::Array(vec![v]));
    let text = value.canonical_json().unwrap();
    assert_eq!(json::parse_value(text.as_bytes()).unwrap(), value);
    assert_eq!(
        json::from_json(&json::to_json(&value).unwrap()).unwrap(),
        value
    );

    let too_deep = format!("[{text}]");
    assert!(json::parse_value(too_deep.as_bytes()).is_err());
    assert!(json::parse_json(too_deep.as_bytes()).is_err());
    let response = format!(r#"{{"ok":true,"value":{text}}}"#);
    let decoded = CallEnvelope::decode(response.as_bytes()).unwrap();
    assert_eq!(decoded.value, Some(json::to_json(&value).unwrap()));
    assert!(CallEnvelope::decode(format!("{response} true").as_bytes()).is_err());
    let invalid = format!(r#"{{"ok":true,"value":{too_deep}}}"#);
    assert!(CallEnvelope::decode(invalid.as_bytes()).is_err());
    for (details, valid) in [(&text, true), (&too_deep, false)] {
        let body = format!(r#"{{"ok":false,"code":"oops","message":"no","details":{details}}}"#);
        assert_eq!(CallEnvelope::decode(body.as_bytes()).is_ok(), valid);
        let problem = Problem::from_body(422, body.as_bytes(), None);
        assert_eq!(problem.code, "oops");
        assert_eq!(problem.details.is_some(), valid);
    }
    assert!(json::parse_value(b"null true").is_err());
    assert!(json::parse_json(b"null true").is_err());
}

#[test]
fn typed_records_bound_each_argument_independently_of_the_envelope() {
    use flower_sdk::value::MAX_VALUE_DEPTH;
    use request::{MutationRequest, TransactionRequest};

    let value = format!(
        "{}null{}",
        "[".repeat(MAX_VALUE_DEPTH),
        "]".repeat(MAX_VALUE_DEPTH)
    );
    let call = format!(r#""db":"d","module":"m","name":"n","args":{value}"#);
    let body = format!("{{{call}}}");
    let request: MutationRequest = json::decode_record(body.as_bytes()).unwrap();
    assert_eq!(
        request.call.args,
        json::parse_json(value.as_bytes()).unwrap()
    );
    for bad in [
        format!(r#"{{{call},"args":null}}"#),
        format!("{body} true"),
        format!(r#"{{{call},"credentials":[{value}]}}"#),
    ] {
        assert!(json::decode_record::<MutationRequest>(bad.as_bytes()).is_err());
    }
    for (args, valid) in [(value.clone(), true), (format!("[{value}]"), false)] {
        let txn = format!(r#"{{"steps":[{{"db":"d","module":"m","method":"n","args":{args}}}]}}"#);
        assert_eq!(
            json::decode_record::<TransactionRequest>(txn.as_bytes()).is_ok(),
            valid
        );
    }
}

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
    // Index components use the rendered guest value. Numeric equality alone
    // would miss a decoder turning the stored key -0 into 0.
    let row = r#"{"n":-0}"#;
    assert_eq!(
        json::parse_value(row.as_bytes())
            .unwrap()
            .canonical_json()
            .unwrap(),
        row
    );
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
    let entity = format!(
        r#"{{{call},"expected_entity_version":"e1.{}"}}"#,
        "0".repeat(64)
    );
    let entity: request::EntityMutationRequest = serde_json::from_str(&entity).unwrap();
    for request in [query, mutation.call, watch.call, stored.call, entity.call] {
        assert_eq!(request.args, expected);
        assert_eq!(request.credentials.as_ref(), Some(&expected));
        assert_eq!(request.principal.unwrap().claims.as_ref(), Some(&expected));
    }
    let duplicate = format!(r#"{{{call},"args":null}}"#);
    assert!(serde_json::from_str::<MutationRequest>(&duplicate).is_err());
    assert!(serde_json::from_str::<WatchRequest>(&duplicate).is_err());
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
fn read_token_encoding_obeys_the_decoders_header_limit() {
    let mut token = ReadToken {
        version: VERSION,
        database: "db".into(),
        group: "root".into(),
        incarnation: Incarnation(1),
        revision: Revision(0),
        position: LogPosition(0),
    };
    // Include escaped and multibyte names. The limit applies to the
    // base64url header, not the unescaped names or their character count.
    token.database = "中\n".repeat(1000);
    let remaining = 6144 - serde_json::to_vec(&token).unwrap().len();
    token.database.push_str(&"x".repeat(remaining));
    token.validate_header().unwrap();
    let text = token.encode().unwrap();
    assert_eq!(text.len(), 8192);
    assert_eq!(ReadToken::decode(&text).unwrap(), token);
    token.database.push('x');
    assert!(token.validate_header().is_err());
    assert!(token.encode().is_err());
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
        version: SYNC_VERSION,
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
    for version in [0, 1, 2, 26, 27, 0x5926, 0x5927, 0x5937, SYNC_VERSION + 1] {
        batch.version = version;
        assert!(batch.validate(4).is_err());
    }
}

#[test]
fn problem_round_trip_distinguishes_null_details_from_missing_details() {
    for body in [serde_json::json!({}), serde_json::json!({"details": null})] {
        let problem = Problem::from_body(502, &serde_json::to_vec(&body).unwrap(), None);
        assert_eq!(problem.details.as_ref(), body.get("details"));
        let encoded = serde_json::to_vec(&problem).unwrap();
        let restored: Problem = json::decode_record(&encoded).unwrap();
        assert_eq!(restored, problem);
        let envelope = serde_json::json!({"problem": problem});
        let explicit = Problem::from_body(502, &serde_json::to_vec(&envelope).unwrap(), None);
        assert_eq!(explicit, problem);
    }
}

#[test]
fn retry_wait_respects_both_http_and_flower_deadlines() {
    let legacy = br#"{"ok":false,"code":"overloaded","message":"full","retry_after_ms":2500}"#;
    let extended = br#"{"ok":false,"code":"overloaded","message":"full","problem":{
        "status":503,"code":"overloaded","message":"full","origin":"admission",
        "execution":"not_started","retryable":true,"retry_after_ms":2500}}"#;
    let mixed = br#"{"ok":false,"code":"overloaded","message":"full","retry_after_ms":2500,
        "problem":{"status":503,"code":"overloaded","message":"full","origin":"admission",
        "execution":"not_started","retryable":true}}"#;
    let shorter_problem =
        br#"{"ok":false,"code":"overloaded","message":"full","retry_after_ms":2500,
        "problem":{"status":503,"code":"overloaded","message":"full","origin":"admission",
        "execution":"not_started","retryable":true,"retry_after_ms":100}}"#;
    for body in [
        legacy.as_slice(),
        extended.as_slice(),
        mixed.as_slice(),
        shorter_problem.as_slice(),
    ] {
        for (header, expected) in [(None, 2500), (Some(1000), 2500), (Some(4000), 4000)] {
            let problem = Problem::from_body(503, body, header);
            assert_eq!(problem.retry_after_ms, Some(expected));
        }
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
}

#[test]
fn guarded_refusal_requires_a_redacted_envelope_and_keeps_legacy_rules() {
    let conflict = serde_json::json!({
        "ok": false, "code": "stale_entity", "message": "the edit is stale",
        "duplicate": true, "receipt_recorded": true
    });
    let decode = |value| serde_json::from_value::<CallEnvelope>(value).unwrap();
    assert!(decode(conflict.clone()).validate_entity().is_ok());
    assert!(decode(conflict.clone()).validate(true).is_err());
    for (field, value) in [
        ("revision", serde_json::json!(42)),
        ("position", serde_json::json!(1)),
        ("details", serde_json::json!({"key":"other"})),
        ("value", serde_json::Value::Null),
        ("receipt_recorded", serde_json::Value::Bool(false)),
    ] {
        let mut malformed = conflict.clone();
        malformed[field] = value;
        assert!(decode(malformed).validate_entity().is_err(), "{field}");
    }
}

#[test]
fn entity_version_uses_one_lossless_author_and_client_contract() {
    use flower_sdk::FlowerType;
    let shown = Versioned {
        value: "dock 3".to_owned(),
        version: EntityVersion("opaque-9007199254740993".into()),
    };
    let wire = serde_json::to_value(&shown).unwrap();
    assert_eq!(json::to_json(&shown.encode().unwrap()).unwrap(), wire);
    assert_eq!(
        Versioned::<String>::decode(json::from_json(&wire).unwrap()).unwrap(),
        shown
    );
    let request: request::EntityMutationRequest = serde_json::from_value(serde_json::json!({
        "db":"depot", "module":"parcels", "name":"save", "args":{"key":"A"},
        "expected_entity_version":shown.version
    }))
    .unwrap();
    assert_eq!(request.expected_entity_version, shown.version);
}

#[test]
fn guarded_request_keeps_literal_fields_and_full_width_numbers() {
    let source = r#"{"db":"depot","module":"parcels","name":"save","args":{"$serde_json::private::RawValue":"literal","key":18446744073709551615},"expected_entity_version":"e1.0000000000000000000000000000000000000000000000000000000000000000"}"#;
    let request: request::EntityMutationRequest = serde_json::from_str(source).unwrap();
    assert_eq!(
        request.call.args["$serde_json::private::RawValue"],
        "literal"
    );
    assert_eq!(request.call.args["key"].as_u64(), Some(u64::MAX));
}
