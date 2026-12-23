use flower_protocol::{Revision, projection::*, request::QueryRequest};
use serde_json::{json, value::to_raw_value};

/// Refresh with UPDATE_FIXTURES=1 cargo test -p flower-protocol --test projection
#[test]
fn projection_fixtures() {
    let mut call = QueryRequest::new("demo", "routes", "route", json!({"driver":"Alice"}));
    call.credentials = Some(json!("test-token"));
    let mut request = Request {
        call,
        version: VERSION,
        projection_version: 1,
        cursor: None,
        limit: Some(1),
        live: false,
    };
    let mut cases = vec![json!({"request": request})];
    request.version += 1;
    cases.push(json!({"invalid_request": request}));
    let history = flower_protocol::WatchHistory {
        group: "east".to_owned(),
        incarnation: flower_protocol::Incarnation(u64::MAX),
    };
    let start = u64::MAX - 4;
    for (base, cursor, revision, value) in [
        (
            None,
            "page",
            start - 1, // The unscanned second stop disappears before continuation.
            Some(json!({"label":"One","note":null})),
        ),
        (Some("page"), "a", start, None),
        (Some("a"), "b", start + 1, Some(json!({"label":"One"}))),
        (Some("a"), "b2", start + 1, Some(json!({"label":"One"}))),
        (Some("b"), "c", start + 2, None),
        (Some("c"), "d", u64::MAX, None),
    ] {
        let changes = if matches!(cursor, "a" | "d") {
            Vec::new()
        } else {
            vec![("p1".into(), value.map(|row| to_raw_value(&row).unwrap()))]
        };
        let page = Page {
            version: VERSION,
            kind: if revision <= start {
                Kind::Bootstrap
            } else {
                Kind::Delta
            },
            base: base.map(str::to_string),
            cursor: cursor.into(),
            revision: Revision(revision),
            history: history.clone(),
            complete: cursor != "page",
            examined: changes.len(),
            changes,
        };
        let encoded = serde_json::to_string(&Reply::Page(page)).unwrap();
        let decoded: Page = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded.revision.0, revision);
        cases.push(json!({"response": decoded}));
    }
    cases.push(json!({"gap":{"held":"a","received":cases[6]["response"]}}));
    for reason in [Reset::Invalid, Reset::Scope, Reset::Retry, Reset::Expired] {
        cases.push(json!({"response":Reply::from(reason)}));
    }
    cases.push(json!({"response": Reply::Page(Page {
        version: VERSION,
        kind: Kind::Bootstrap,
        base: None,
        cursor: "fresh".into(),
        revision: Revision(u64::MAX),
        history,
        complete: true,
        changes: vec![],
        examined: 0,
    })}));
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/fixtures/projection-v1.json");
    let rows = cases.iter().map(ToString::to_string).collect::<Vec<_>>();
    let bytes = format!("[\n  {}\n]\n", rows.join(",\n  "));
    if std::env::var_os("UPDATE_FIXTURES").is_some() {
        std::fs::write(path, &bytes).unwrap();
    }
    assert_eq!(std::fs::read_to_string(path).unwrap(), bytes);
}

#[test]
fn projection_selection_and_credentials_preserve_the_call_values() {
    let values = r#"[1e-4,{"$serde_json::private::Number":"2.5"},{"$serde_json::private::RawValue":"null"}]"#;
    let request = format!(
        r#"{{"db":"sdk","module":"routes","name":"route","args":{values},"credentials":{values},"projection_version":3,"version":1,"live":true,"cursor":"abc","limit":40}}"#
    );
    let parsed: Request = serde_json::from_str(&request).unwrap();
    let expected = flower_protocol::json::parse_json(values.as_bytes()).unwrap();
    assert_eq!(parsed.call.args, expected);
    assert_eq!(parsed.call.credentials.as_ref(), Some(&expected));
    assert_eq!(parsed.projection_version, 3);
    assert_eq!(parsed.cursor.as_deref(), Some("abc"));
    assert!(parsed.live);
    assert_eq!(parsed.page_limit(), Ok(40));
}

#[test]
fn compact_bootstrap_requires_identical_authorized_objects() {
    fn reply(kind: Kind, rows: &[Option<&str>]) -> Reply {
        Reply::Page(Page {
            version: VERSION,
            kind,
            base: Some("a".into()),
            cursor: "b".into(),
            revision: Revision(42),
            history: flower_protocol::WatchHistory {
                group: "east".into(),
                incarnation: flower_protocol::Incarnation(7),
            },
            complete: false,
            changes: rows
                .iter()
                .enumerate()
                .map(|(i, row)| {
                    (
                        format!("p{i}"),
                        row.map(|raw| serde_json::from_str(raw).unwrap()),
                    )
                })
                .collect(),
            examined: rows.len(),
        })
    }

    let raw = r#"{"note":null,"n":1e-4,"$serde_json::private::RawValue":"literal"}"#;
    let row = Some(raw);
    let page = reply(Kind::Bootstrap, &[row, row]);
    let standard = serde_json::to_string(&page).unwrap();
    let compact = serde_json::to_string(&page.wire()).unwrap();
    assert!(compact.contains(r#""keys":["p0","p1"]"#));
    assert_eq!(
        compact,
        standard.replace(
            &format!(r#""changes":[["p0",{raw}],["p1",{raw}]]"#),
            &format!(r#""keys":["p0","p1"],"shared":{raw}"#),
        )
    );
    let limit = format!(r#"{{"s":"{}"}}"#, "é".repeat(508));
    assert_eq!(limit.len(), 1024);
    let full = reply(Kind::Bootstrap, &[Some(&limit), Some(&limit)]);
    assert!(
        serde_json::to_string(&full.wire())
            .unwrap()
            .contains(r#""shared":"#)
    );
    let large = format!(r#"{{"s":"{}!"}}"#, "é".repeat(508));
    for fallback in [
        reply(Kind::Delta, &[row, row]),
        reply(Kind::Bootstrap, &[]),
        reply(Kind::Bootstrap, &[row]),
        reply(Kind::Bootstrap, &[row, row, None]),
        reply(Kind::Bootstrap, &[None, row]),
        reply(Kind::Bootstrap, &[row, row, Some("{}")]),
        reply(Kind::Bootstrap, &[Some(r#"{"n":1}"#), Some(r#"{"n":1.0}"#)]),
        reply(Kind::Bootstrap, &[Some(&large), Some(&large)]),
        reply(Kind::Bootstrap, &[Some("[]"), Some("[]")]),
        Reply::from(Reset::Scope),
    ] {
        assert_eq!(
            serde_json::to_string(&fallback.wire()).unwrap(),
            serde_json::to_string(&fallback).unwrap()
        );
    }
}
