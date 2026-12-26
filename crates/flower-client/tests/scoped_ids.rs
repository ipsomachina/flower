use flower_client::RetryIdentity;
use serde::Deserialize;

#[derive(Deserialize)]
struct Vector {
    incarnation: String,
    epoch: String,
    intent: String,
    key: String,
}

/// Shared with the browser SDK's protocol test, including u64::MAX.
#[test]
fn scoped_request_id_vectors() {
    let vectors: Vec<Vector> =
        serde_json::from_str(include_str!("fixtures/scoped-ids.json")).unwrap();
    for vector in vectors {
        let identity = RetryIdentity {
            incarnation: u64::from_str_radix(&vector.incarnation, 16).unwrap(),
            epoch: vector.epoch.parse().unwrap(),
            min_epoch: 0,
            epoch_ms: None,
            initialized: true,
        };
        assert_eq!(identity.request_id(vector.intent.as_bytes()), vector.key);
    }
}
