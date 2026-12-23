//! Generate the shared wire contract through the hub's delivery decision and
//! the HTTP handler's actual axum SSE encoder. The second queue always gets
//! the complete independently rendered query result.
use super::*;
use axum::response::{IntoResponse, Sse};
use flower_protocol::{Incarnation, WatchHistory};

async fn frame(message: HubMessage, history: &WatchHistory) -> String {
    let events = tokio_stream::once(crate::api::hub_event(message, &history.group));
    let body = Sse::new(events).into_response().into_body();
    let bytes = axum::body::to_bytes(body, flower_protocol::pagination::MAX_PAGE_BYTES)
        .await
        .unwrap();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test]
async fn maximum_numbered_snapshot_includes_its_entire_wire_envelope() {
    let group =
        flower_cluster::group::GroupId::new(&"g".repeat(flower_cluster::group::MAX_NAME), u64::MAX)
            .unwrap()
            .to_string();
    let history = WatchHistory {
        group,
        incarnation: Incarnation(u64::MAX),
    };
    let value = format!(
        r#""{}""#,
        "x".repeat(crate::api::pagination::MAX_WINDOW_BYTES - 2)
    );
    let event = HubEvent {
        clamped: false,
        incarnation: u64::MAX,
        revision: u64::MAX,
        id: u64::MAX,
        evaluated_ms: 0,
        value: value.into(),
    };
    let wire = frame(HubMessage::Snapshot(event), &history).await;
    assert_eq!(wire.len(), flower_protocol::pagination::MAX_PAGE_BYTES);
}

fn document(step: usize) -> Value {
    let changing = match step {
        0 => r#"{"a/b~":{"":null},"list":[1,3],"remove":null}"#,
        1 => r#"{"a/b~":{"":false},"added":null,"list":[1,2,3]}"#,
        _ => r#"{"a/b~":{"":true},"added":null,"list":[2,3]}"#,
    };
    let Value::Object(mut object) = flower_engine::json::parse_value(changing.as_bytes()).unwrap()
    else {
        unreachable!()
    };
    object.insert("pad".into(), Value::String("abcdefgh".repeat(48)));
    object.insert(
        "zero".into(),
        Value::Number(if step == 1 { -0.0 } else { 0.0 }),
    );
    let adjacent = f64::from_bits(1.0_f64.to_bits() + step as u64);
    object.insert("near".into(), Value::Number(adjacent));
    // Flower renders the largest finite floats as 309 integer digits.
    let boundary = [f64::MAX, f64::MIN, 2.0_f64.next_down()][step];
    object.insert("boundary".into(), Value::Number(boundary));
    Value::Object(object)
}

#[tokio::test]
async fn snapshot_and_patch_subscribers_receive_the_same_ids_and_history() {
    // IDs can skip and a later clock evaluation can share a revision.
    let first_id = (1 << 53) + 1;
    let revision = u64::MAX - 2;
    let history = WatchHistory {
        group: "fixture".into(),
        incarnation: Incarnation(first_id),
    };
    let (mut deltas, mut patched) = subscriber(0, u64::MAX);
    deltas.deltas = true;
    deltas.authorized_incarnation = history.incarnation.0;
    let (mut snapshots, mut whole) = subscriber(1, u64::MAX);
    snapshots.authorized_incarnation = history.incarnation.0;
    let mut entry = entry(vec![deltas, snapshots]);
    let mut frames = Vec::new();
    let mut oracle = Vec::new();

    for (i, value) in [document(0), document(1), document(2), Value::Null]
        .iter()
        .enumerate()
    {
        let next = Arc::new(HubEvent {
            clamped: false,
            incarnation: history.incarnation.0,
            id: first_id + 3 * i as u64,
            revision: revision + (i / 2) as u64,
            evaluated_ms: (i + 1) as u64,
            value: render(value).unwrap().into(),
        });
        let candidate = entry
            .last
            .as_ref()
            .and_then(|last| delta(last, &next.value));
        entry.publish(next, candidate.as_ref(), None);
        frames.push(frame(patched.try_recv().unwrap(), &history).await);
        oracle.push(frame(whole.try_recv().unwrap(), &history).await);
    }
    assert!(frames[0].starts_with("event: snapshot\n"));
    assert!(frames[1].starts_with("event: patch\n"));
    assert!(frames[2].starts_with("event: patch\n"));
    assert!(frames[3].starts_with("event: snapshot\n"));
    let details = (0..flower_sdk::value::MAX_VALUE_DEPTH)
        .fold(Value::Null, |value, _| Value::Array(vec![value]));
    let failure = flower_sdk::Failure::with_details("QUERY_STOPPED", "Query stopped", details);
    let terminal = frame(
        HubMessage::from_error(&NodeError::application(failure)),
        &history,
    )
    .await;
    let data = |frame: &str| {
        let json = frame
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .unwrap();
        flower_protocol::json::parse_json(json.as_bytes()).unwrap()
    };
    for (frame, full) in frames.iter().zip(oracle) {
        let patch = data(frame);
        let full = data(&full);
        assert_eq!(patch["revision"], full["revision"]);
        assert_eq!(patch["id"], full["id"]);
        assert_eq!(full["history"], serde_json::to_value(&history).unwrap());
    }
    assert!(terminal.starts_with("event: error\n"));
    assert!(terminal.contains("QUERY_STOPPED"));
}
