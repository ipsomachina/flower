use flower_protocol::*;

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
fn rendered_finite_numbers_keep_their_bits_in_protocol_json() {
    for number in [
        f64::MAX,
        f64::MIN,
        2.0_f64.next_down(),
        -0.0,
        0.0,
        f64::from_bits(1),
    ] {
        let wire = json::to_json(&flower_sdk::Value::Number(number)).unwrap();
        assert_eq!(wire.as_f64().unwrap().to_bits(), number.to_bits());
    }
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
        version: u32::from(VALUE_FORMAT),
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
    batch.version += 1;
    assert!(batch.validate(4).is_err());
}

#[test]
fn retry_advice_and_execution_certainty_are_independent() {
    let proxy = Problem::from_body(422, b"proxy could not decode upstream", None);
    assert_eq!(proxy.origin, Origin::Host);
    assert_eq!(proxy.execution, Execution::Unknown);
    assert!(unresolved_outcome("receipt_released"));
    assert!(unresolved_outcome("retry_session_closed"));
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
fn guarded_request_retains_the_original_numeric_tokens() {
    let source = r#"{"db":"depot","module":"parcels","name":"save","args":{"key":[-0,1.999999999999999999]},"expected_entity_version":"opaque"}"#;
    let request: request::EntityMutationRequest<Box<serde_json::value::RawValue>> =
        serde_json::from_str(source).unwrap();
    assert_eq!(
        request.call.args.get(),
        r#"{"key":[-0,1.999999999999999999]}"#
    );
}
