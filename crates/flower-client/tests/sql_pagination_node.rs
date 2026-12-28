//! Run with `node examples/sql-pagination/native-test.mjs` to provision an isolated node.
use std::{env, io, time::Duration};

use flower_client::{
    FlowerClient, RequestOptions,
    pagination::{CursorMode, NumberedPage, PageState, PageWatch},
    watch::WatchOptions,
};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Parcel {
    id: String,
    priority: u32,
    label: String,
}

async fn oracle(endpoint: &str, credential: &str, args: &Value) -> Vec<Parcel> {
    let bytes = reqwest::Client::new().post(format!("{endpoint}/v1/query")).header("content-type","application/json")
        .body(json!({"db":"dispatch","module":"parcels","name":"reference","args":args,"credentials":credential}).to_string())
        .send().await.unwrap().error_for_status().unwrap().bytes().await.unwrap();
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(reply["ok"], true);
    serde_json::from_value(reply["value"].clone()).unwrap()
}

async fn live(view: &mut PageWatch<Parcel>) -> NumberedPage<Parcel> {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            match view.next().await {
                PageState::Live(p) => return p,
                PageState::Synchronizing => {}
                other => panic!("expected a live authorized window, got {other:?}"),
            }
        }
    })
    .await
    .expect("latest committed window")
}

/// The launcher owns the dispatcher credential and acknowledges a completed mutation.
fn mutate(step: &str) -> u64 {
    println!("FLOWER_STAGE {step}");
    let mut line = String::new();
    io::stdin().read_line(&mut line).unwrap();
    line.trim()
        .parse()
        .expect("committed revision from launcher")
}

fn compare(page: &NumberedPage<Parcel>, target: u64, rows: &[Parcel]) {
    let count = (rows.len() as u64).div_ceil(25);
    let effective = target.min(count.max(1));
    let offset = (effective as usize - 1) * 25;
    assert_eq!(page.window.page, effective);
    assert_eq!(page.window.page_count, count);
    assert_eq!(page.window.total, rows.len() as u64);
    assert_eq!(
        page.window.rows,
        &rows[offset..(offset + 25).min(rows.len())]
    );
    assert_eq!(page.window.has_previous, effective > 1);
    assert_eq!(page.window.has_next, effective < count);
}

#[tokio::test]
#[ignore = "the native-test.mjs launcher supplies a seeded node and commit acknowledgments"]
async fn typed_cursor_window_and_export_follow_real_commits() {
    let endpoint = env::var("FLOWER_ENDPOINT").unwrap();
    let credential = env::var("FLOWER_ALICE").unwrap();
    let client = FlowerClient::builder(&endpoint).build().unwrap();
    let args = json!({"org":"north","driver":"Alice"});
    let query = client
        .sql_pages::<Parcel>("dispatch", "parcels", "route", &args)
        .unwrap()
        .with_credentials(json!(credential));
    let opts = RequestOptions::default();
    let baseline = oracle(&endpoint, &credential, &args).await;
    assert_eq!(baseline.len(), 201);
    let mut view = query.watch(25, 9, WatchOptions::default()).unwrap();
    compare(&live(&mut view).await, 9, &baseline);
    let old = query
        .after(CursorMode::Export, 25, None, &opts)
        .await
        .unwrap();
    let moving = query
        .after(CursorMode::Moving, 25, None, &opts)
        .await
        .unwrap();
    assert_eq!(old.rows, baseline[..25]);
    let rev = mutate("move");
    let changed = live(&mut view).await;
    assert_eq!(changed.version.revision, rev);
    let rows = oracle(&endpoint, &credential, &args).await;
    compare(&changed, 9, &rows);
    assert_eq!(changed.window.page, 8);
    assert_eq!(rows.len(), 200);
    let next = query
        .after(CursorMode::Moving, 25, moving.cursor.as_deref(), &opts)
        .await
        .unwrap();
    assert_eq!(next.rows, rows[25..50]);
    let restart = query
        .after(CursorMode::Export, 25, old.cursor.as_deref(), &opts)
        .await
        .unwrap_err();
    assert_eq!(restart.code(), Some("cursor_restart"));

    let mut output = vec![];
    let mut cursor = None;
    loop {
        let p = query
            .after(CursorMode::Export, 25, cursor.as_deref(), &opts)
            .await
            .unwrap();
        assert_eq!(p.version.revision, rev);
        assert_eq!(p.rows.len(), 25);
        if cursor.is_some() {
            let replay = query
                .after(CursorMode::Export, 25, cursor.as_deref(), &opts)
                .await
                .unwrap();
            assert_eq!(replay.version, p.version);
            assert_eq!(replay.rows, p.rows);
        }
        output.extend(p.rows);
        if p.done {
            break;
        }
        cursor = p.cursor;
    }
    assert_eq!(output, rows);
    // Requests received while the stream was closed at the clamp must be visible on reconnect.
    let latest = mutate("grow");
    let regrown = live(&mut view).await;
    assert_eq!(regrown.version.revision, latest);
    compare(&regrown, 8, &oracle(&endpoint, &credential, &args).await);
    assert_eq!(regrown.window.page, 8);
    assert_eq!(regrown.window.total, 201);
    view.go_to(2).unwrap();
    view.go_to(9).unwrap();
    compare(
        &live(&mut view).await,
        9,
        &oracle(&endpoint, &credential, &args).await,
    );
    mutate("revoke");
    let refused = tokio::time::timeout(Duration::from_secs(15), view.next())
        .await
        .unwrap();
    assert!(matches!(refused, PageState::Denied(_)), "{refused:?}");
    assert!(matches!(view.next().await, PageState::Closed));
    assert!(query.numbered(25, 1, &opts).await.is_err());
}
