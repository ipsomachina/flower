use flower_client::{
    CommandOutbox, CommandStatus, CommandStore, FileCommandStore, RetryIdentity,
    testing::MockTransport,
};
use flower_sdk::MutationOp;
use serde_json::{Value, json};
use std::sync::Arc;

// Written by FileCommandStore at 1626f1d using the normal enqueue/execute path.
// Command 2 was prepared with a nested 2^100. The previous encoder kept only
// the float spelling 1.2676506002282293e+30 in its argument array.
const LEGACY: &[u8] = include_bytes!("fixtures/pre-format-2.journal");

fn id(index: u8) -> String {
    format!("f1:0000000000000009:2:{index:064x}")
}

#[test]
fn export_previous_journal_for_reconciliation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.journal");
    let bytes = [LEGACY, b"{torn"].concat();
    std::fs::write(&path, &bytes).unwrap();
    let records = FileCommandStore::export_legacy(&path).unwrap();
    assert_eq!(records.len(), 11);
    let transitions: Vec<_> = records
        .iter()
        .map(|r| (r.request_id.clone(), r.generation, r.status))
        .collect();
    use CommandStatus::{Pending, Rejected, Sending, Succeeded, Unknown};
    assert_eq!(
        transitions,
        [
            (id(1), 0, Pending),
            (id(2), 0, Pending),
            (id(3), 0, Pending),
            (id(3), 1, Sending),
            (id(3), 2, Unknown),
            (id(4), 0, Pending),
            (id(4), 1, Sending),
            (id(4), 2, Succeeded),
            (id(5), 0, Pending),
            (id(5), 1, Sending),
            (id(5), 2, Rejected),
        ]
    );
    for (record, line) in records
        .iter()
        .zip(std::str::from_utf8(LEGACY).unwrap().lines())
    {
        assert_eq!(
            record.numeric_argument_precision_unknown,
            record.request_id == id(2)
        );
        // The entire original record, including numeric spellings, survives export.
        assert_eq!(
            record.record.get(),
            line.split_once(r#","record":"#)
                .unwrap()
                .1
                .strip_suffix('}')
                .unwrap()
        );
    }
    assert!(records[1].record.get().contains("1.2676506002282293e+30"));
    let value = |index: usize| serde_json::from_str::<Value>(records[index].record.get()).unwrap();
    assert_eq!(value(4)["attempts"], 1);
    assert_eq!(
        value(4)["failure"],
        json!({"execution":"unknown","source":"Timeout"})
    );
    assert_eq!(
        value(7)["outcome"],
        json!({
            "value":"done", "revision":"7", "position":"12", "duplicate":true,
            "request_id":id(4), "read_token":null
        })
    );
    assert_eq!(
        value(10)["failure"]["source"]["Business"]["receipt_recorded"],
        true
    );
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
}

#[test]
fn legacy_export_preserves_literal_json_keys_and_scalar_spellings() {
    // Historical digests of the sorted records, computed independently of the reader.
    let args = r#"{"$serde_json::private::RawValue":"12"}"#;
    let receipt = r#"{"$serde_json::private::Number":[18446744073709551615,-0.0,12.25]}"#;
    let bytes = std::str::from_utf8(LEGACY)
        .unwrap()
        .replace(r#""untouched""#, args)
        .replace(
            "8ab7b1549b975966fb7a68604fff1f0114888e90fc7d7e242506ce5e9c6cc018",
            "f2060f9a8a7af5611b6409ded34ea9875d15bc7abac9829fecdeb172ae8ba501",
        )
        .replace(r#""done""#, receipt)
        .replace(
            "7182f18e0e1662689afdf153e2cd27e4035c925e5e1f21248b509368a78eca49",
            "ea87b0e0b0c52738ce1ceefbd441fdcc61f750bfad16eb19688264342686730e",
        );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.journal");
    std::fs::write(&path, bytes).unwrap();
    let records = FileCommandStore::export_legacy(path).unwrap();
    assert!(serde_json::to_string(&records[0]).unwrap().contains(args));
    assert!(records[0].record.get().contains(args));
    assert!(!records[0].numeric_argument_precision_unknown);
    assert!(records[7].record.get().contains(receipt));
}

#[test]
fn legacy_export_rejects_tampering_and_versioned_entries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.journal");
    let original = std::str::from_utf8(LEGACY).unwrap();
    for (tampered, error) in [
        (
            original.replacen("untouched", "tampered", 1),
            "checksum mismatch",
        ),
        (
            original.replacen(
                r#""value":"done""#,
                r#""\u0076alue":"other","value":"done""#,
                1,
            ),
            "duplicate object name",
        ),
        (
            original.replacen('{', r#"{"version":0,"#, 1),
            "expected an unversioned",
        ),
        (
            original.replacen('{', r#"{"version":2,"#, 1),
            "expected an unversioned",
        ),
    ] {
        std::fs::write(&path, &tampered).unwrap();
        let failure = FileCommandStore::export_legacy(&path).unwrap_err();
        assert!(failure.to_string().contains(error), "{failure}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), tampered);
    }
}

#[tokio::test]
async fn ordinary_journal_preserves_signed_zero_across_reopen_and_cas() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.journal");
    let mock = MockTransport::scripted([]);
    let scope = mock.client().database("db").module("app");
    let op = MutationOp::<flower_sdk::Value, String>::new("put");
    let command = scope
        .prepare_with_identity(
            &op,
            &flower_sdk::Value::Number(-0.0),
            &RetryIdentity {
                incarnation: 9,
                epoch: 2,
                min_epoch: 1,
                epoch_ms: None,
                initialized: true,
            },
        )
        .unwrap();
    let outbox = CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
    outbox.enqueue(&scope, &op, &command).await.unwrap();
    drop(outbox);
    let reopened = CommandOutbox::new(Arc::new(FileCommandStore::open(&path).unwrap()));
    let record = reopened
        .resume(&scope, &op, command.request_id())
        .await
        .unwrap()
        .status()
        .await
        .unwrap();
    assert_eq!(record.status, CommandStatus::Pending);
    assert_eq!(record.command, serde_json::to_value(&command).unwrap());
    assert!(record.command["args"].as_f64().unwrap().is_sign_negative());
    let store = FileCommandStore::open(&path).unwrap();
    // Downstream arbitrary_precision can retain a decimal that rounds to
    // negative zero. Preserve every distinction available to the caller.
    let mut underflow = record.clone();
    underflow.command["args"] = serde_json::from_str("-1e-9999").unwrap();
    assert_eq!(
        underflow.command["args"].as_f64().unwrap().to_bits(),
        (-0.0_f64).to_bits()
    );
    let distinguishable = underflow.command != record.command;
    assert_eq!(store.insert(underflow).await.is_err(), distinguishable);
    let mut altered = record.clone();
    altered.command["args"] = json!(0.0);
    assert!(store.insert(altered.clone()).await.is_err());
    altered.generation += 1;
    assert!(store.compare_exchange(0, altered).await.is_err());
    assert_eq!(
        store
            .get(command.request_id())
            .await
            .unwrap()
            .unwrap()
            .generation,
        0
    );
    let bytes = std::fs::read_to_string(&path).unwrap();
    let altered = bytes.replace("-0.0", "0.0");
    assert_ne!(altered, bytes);
    std::fs::write(&path, altered).unwrap();
    assert!(
        FileCommandStore::open(&path)
            .err()
            .unwrap()
            .to_string()
            .contains("checksum mismatch")
    );
}

#[tokio::test]
async fn earlier_checksummed_records_stay_readable_without_rewriting() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("commands.journal");
    std::fs::write(&path, LEGACY).unwrap();
    let store = FileCommandStore::open(&path).unwrap();
    assert_eq!(store.list().await.unwrap().len(), 5);
    assert_eq!(
        store.get(&id(3)).await.unwrap().unwrap().status,
        CommandStatus::Unknown
    );
    assert_eq!(std::fs::read(path).unwrap(), LEGACY);
}

#[test]
fn restoring_an_integer_command_or_transaction_checks_its_original_spelling() {
    let mock = MockTransport::scripted([]);
    let scope = mock.client().database("db").module("app");
    let op = MutationOp::<i64, String>::new("put");
    let command = scope
        .prepare_with_identity(
            &op,
            &2,
            &RetryIdentity {
                incarnation: 9,
                epoch: 2,
                min_epoch: 1,
                epoch_ms: None,
                initialized: true,
            },
        )
        .unwrap();
    let transaction = flower_client::TypedTransaction::new()
        .step("db", "app", &op, &2)
        .unwrap();
    let command = serde_json::to_string(&command).unwrap();
    let snapshot = serde_json::to_string(&transaction).unwrap();
    for token in ["2.0", "1.99999999999999999999"] {
        let change = |text: &str| text.replace(r#""args":2"#, &format!(r#""args":{token}"#));
        assert_ne!(command, change(&command));
        assert_ne!(snapshot, change(&snapshot));
        let ok = token == "2.0";
        assert_eq!(scope.restore(&op, change(&command).as_bytes()).is_ok(), ok);
        assert_eq!(
            transaction.restore(change(&snapshot).as_bytes()).is_ok(),
            ok
        );
    }
    assert!(mock.requests().is_empty());
}
