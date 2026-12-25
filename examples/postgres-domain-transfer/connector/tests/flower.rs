//! Exercise the real HTTP adapter against a loopback peer that can consume a
//! complete request and close the connection without returning its outcome.
mod db;
use anyhow::{Context, Result, ensure};
use delivery_connector::{
    flower::{Claims, Flower, FlowerError},
    outbound::{self, PAGE},
    pg::Pg,
    processes::Postgres,
};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant, SystemTime};

#[derive(Debug)]
struct Request {
    received: Instant,
    path: String,
    bytes: Vec<u8>,
}
impl Request {
    fn payload(&self) -> Value {
        serde_json::from_slice(&self.bytes).unwrap()
    }
}

type Reply<'a> = Option<(u16, &'a str, &'a str)>;
const ADVERTISED: Reply<'_> = Some((200, "", r#"{"ok":true,"items":[],"batch_complete":true}"#));
const TOKEN_ERROR: &str = r#"{"ok":false,"code":"INVALID_VALUE","message":"claim token mismatch"}"#;

fn serve(
    listener: TcpListener,
    stop: mpsc::Receiver<()>,
    replies: &[Reply<'_>],
) -> Result<Vec<Request>> {
    let mut calls = Vec::new();
    loop {
        let (mut socket, _) = match listener.accept() {
            Ok(pair) => pair,
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                if !matches!(
                    stop.recv_timeout(Duration::from_millis(2)),
                    Err(mpsc::RecvTimeoutError::Timeout)
                ) {
                    break;
                }
                continue;
            }
            Err(err) => return Err(err.into()),
        };
        // BSD sockets inherit O_NONBLOCK from the listening descriptor.
        socket.set_nonblocking(false)?;
        socket.set_read_timeout(Some(Duration::from_secs(10)))?;
        let mut reader = BufReader::new(&socket);
        let mut line = String::new();
        reader.read_line(&mut line)?;
        ensure!(line.starts_with("POST "), "unexpected request {line}");
        let path = line
            .split_whitespace()
            .nth(1)
            .context("missing target")?
            .to_owned();
        let mut length = None;
        loop {
            line.clear();
            ensure!(reader.read_line(&mut line)? > 0, "incomplete headers");
            if line == "\r\n" {
                break;
            }
            if let Some((key, value)) = line.split_once(':')
                && key.eq_ignore_ascii_case("content-length")
            {
                length = Some(value.trim().parse::<usize>()?);
            }
        }
        let mut bytes = vec![0; length.context("missing content-length")?];
        reader.read_exact(&mut bytes)?;
        let response = replies.get(calls.len()).context("extra delivery")?;
        calls.push(Request {
            received: Instant::now(),
            path,
            bytes,
        });
        if let Some((status, headers, body)) = response {
            write!(
                socket,
                "HTTP/1.1 {status} Test\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )?;
        }
    }
    ensure!(
        calls.len() == replies.len(),
        "expected {} requests, received {}",
        replies.len(),
        calls.len()
    );
    Ok(calls)
}

fn responses(
    replies: &[Reply<'_>],
    client: impl FnOnce(&Flower) -> Result<()>,
) -> Result<Vec<Request>> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    listener.set_nonblocking(true)?;
    let flower = Flower::new(
        &format!("http://{}/gateway", listener.local_addr()?),
        "recipient",
        "",
    )?;
    thread::scope(|scope| {
        let (done, stop) = mpsc::channel::<()>();
        let task = scope.spawn(move || serve(listener, stop, replies));
        let result = client(&flower);
        drop(done);
        let calls = task.join().unwrap()?;
        result?;
        Ok(calls)
    })
}
fn poll(f: &Flower) -> Result<Claims> {
    f.poll("jobs", "recipient", 2, 30_000)
}
fn reports() -> [Value; 2] {
    [
        json!({"id":"a","token":"one"}),
        json!({"id":"b","token":"two"}),
    ]
}
fn rejection(result: Result<Claims>) -> Result<FlowerError> {
    result
        .err()
        .context("unexpected successful response")?
        .downcast()
}

#[test]
fn lost_mutation_replays_the_same_id_and_payload() -> Result<()> {
    for keyed in [true, false] {
        let args = json!({"id":"résumé","command_id":"original"});
        let calls = responses(
            &[None, Some((200, "", r#"{"ok":true,"value":"recorded"}"#))],
            |client| {
                let value = if keyed {
                    client.mutate("mark", args.clone())?
                } else {
                    client.mark("résumé", "original")?
                };
                assert_eq!(value, "recorded");
                Ok(())
            },
        )?;
        assert_eq!(calls[0].path, calls[1].path);
        assert_eq!(calls[0].bytes, calls[1].bytes);
        assert_eq!(calls[0].path, "/gateway/v1/mutate");
        let body = calls[0].payload();
        assert_eq!(body["name"], "mark");
        assert_eq!(body["args"], args);
        if keyed {
            assert!(!body["idempotency_key"].as_str().unwrap().is_empty())
        } else {
            assert!(body.get("idempotency_key").is_none())
        }
    }
    Ok(())
}

#[test]
fn lost_poll_does_not_claim_a_second_batch() -> Result<()> {
    responses(&[None], |f| {
        assert_eq!(rejection(poll(f))?.code, "transport");
        Ok(())
    })?;
    Ok(())
}

#[test]
fn lost_chained_settlement_does_not_claim_again() -> Result<()> {
    let next = json!({"owner":"recipient","limit":12,"lease_ms":500});
    let calls = responses(&[None], |f| {
        assert_eq!(
            rejection(f.settle("jobs", &reports()[..1], Some(&next), false))?.code,
            "transport"
        );
        Ok(())
    })?;
    assert_eq!(calls[0].path, "/gateway/v1/queue/complete");
    assert_eq!(calls[0].payload()["next"], next);
    Ok(())
}

#[test]
fn batch_capability_comes_from_the_current_poll() -> Result<()> {
    responses(
        &[ADVERTISED, Some((200, "", r#"{"ok":true,"items":[]}"#))],
        |f| {
            assert!(poll(f)?.batch);
            assert!(!poll(f)?.batch);
            Ok(())
        },
    )?;
    Ok(())
}

#[test]
fn missing_batch_route_stays_disabled_but_a_missing_group_does_not_disable_it() -> Result<()> {
    for (body, code, capable) in [
        ("", "unavailable", false),
        (
            r#"{"ok":false,"code":"unknown_group","message":"partition names no listed group"}"#,
            "unknown_group",
            true,
        ),
    ] {
        let calls = responses(&[ADVERTISED, Some((404, "", body)), ADVERTISED], |f| {
            assert!(poll(f)?.batch);
            let e = rejection(f.settle("jobs", &reports(), None, false))?;
            assert_eq!((e.code.as_str(), e.status), (code, 404));
            assert_eq!(poll(f)?.batch, capable);
            Ok(())
        })?;
        assert_eq!(calls[1].path, "/gateway/v1/queue/complete-batch");
    }
    Ok(())
}

#[test]
fn ambiguous_batch_outcome_never_replays_the_report() -> Result<()> {
    for reply in [
        None,
        Some((404, "", "")),
        Some((503, "", TOKEN_ERROR)),
        Some((200, "", TOKEN_ERROR)),
    ] {
        responses(&[reply], |f| {
            let e = rejection(f.settle("jobs", &reports(), None, false))?;
            let refused = matches!(reply, Some((200, ..)));
            assert_eq!(e.refusal, refused);
            assert_eq!(e.lost_claim(), refused);
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn gateway_outage_keeps_retry_advice_without_repeating_a_poll() -> Result<()> {
    for (status, body, code) in [
        (503, "<p>Upstream offline</p>", "unavailable"),
        (502, r#"{"detail":"upstream offline"}"#, "unavailable"),
        (429, "", "overloaded"),
        (403, "Unauthorized", "HTTP_403"),
    ] {
        responses(&[Some((status, "Retry-After: 3\r\n", body))], |f| {
            let e = rejection(poll(f))?;
            assert_eq!((e.code.as_str(), e.retry_ms), (code, 3000));
            assert_eq!(e.transient(), status != 403);
            Ok(())
        })?;
    }
    let body = r#"{"ok":false,"code":"FENCED","message":"handoff","retry_after_ms":9}"#;
    let start = Instant::now();
    let deadline = httpdate::fmt_http_date(SystemTime::now() + Duration::from_secs(60));
    responses(
        &[Some((503, &format!("Retry-After: {deadline}\r\n"), body))],
        |f| {
            let e = rejection(poll(f))?;
            assert_eq!((e.code.as_str(), e.status), ("FENCED", 503));
            // HTTP dates have second resolution. Bound the observed delay by
            // actual elapsed time instead of changing the process clock.
            assert!(
                e.retry_ms <= 60_001 && e.retry_ms + start.elapsed().as_millis() as u64 >= 58_999
            );
            Ok(())
        },
    )?;
    Ok(())
}

fn claims(versions: impl Iterator<Item = usize>, batch: bool) -> String {
    let items = versions
        .map(|id| {
            json!({
                "id":id.to_string(),"token":format!("token-{id}"),
                "payload":{"adoption":"original","receipt":{
                    "id":"route","command_id":id.to_string(),"version":id
                }}
            })
        })
        .collect::<Vec<_>>();
    json!({"ok":true,"items":items,"batch_complete":batch}).to_string()
}

fn recipient(phase: &str) -> Result<(tempfile::TempDir, Postgres, Pg)> {
    let (logs, pg) = db::start()?;
    outbound::setup(&pg.dsn)?;
    let db = Pg::session(&pg.dsn)?;
    db.execute(
        "UPDATE delivery_bridge.control SET phase=$1, adoption='original'",
        &[phase],
    )?;
    Ok((logs, pg, db))
}

#[test]
fn ambiguous_settlement_reconnects_and_polls_after_the_lease() -> Result<()> {
    let (_logs, pg, db) = recipient("flower")?;
    let denied = Some((
        403,
        "",
        r#"{"ok":false,"code":"forbidden","message":"test finished"}"#,
    ));
    for (count, status, body, capable) in [
        (2, 503, TOKEN_ERROR, true),
        (1, 503, TOKEN_ERROR, true),
        (2, 404, r#"{"ok":false,"code":"not_found"}"#, false),
        (2, 200, r#"{"ok":true}"#, true),
        (1, 200, r#"{"ok":true}"#, true),
    ] {
        let first = claims(1..=count, true);
        let replies = [
            Some((200, "", first.as_str())),
            Some((status, "", body)),
            ADVERTISED,
            denied,
        ];
        let calls = responses(&replies, |f| {
            let e = outbound::run_worker(&pg.dsn, f, false, 750, 0)
                .unwrap_err()
                .downcast::<FlowerError>()?;
            assert_eq!(e.message, "test finished");
            assert_eq!(f.batch_complete(), capable);
            Ok(())
        })?;
        let settle = if count == 1 {
            "complete"
        } else {
            "complete-batch"
        };
        assert_eq!(
            calls
                .iter()
                .map(|r| r.path.rsplit('/').next().unwrap())
                .collect::<Vec<_>>(),
            ["poll", settle, "poll", "poll"]
        );
        assert!(calls[2].received.duration_since(calls[1].received) >= Duration::from_millis(750));
        assert!(calls[3].received.duration_since(calls[2].received) >= Duration::from_millis(250));
    }
    assert_eq!(
        db.one("SELECT count(*) FROM delivery_bridge.receipts", &[])?,
        json!([2])
    );
    Ok(())
}

#[test]
fn lease_settlement_and_unknown_history() -> Result<()> {
    let (_logs, _pg, db) = recipient("adopting")?;
    assert_eq!(
        db.one(
            "SELECT delivery_bridge.apply_event('original','1','route',1)",
            &[]
        )?,
        json!(["deferred"])
    );
    assert_eq!(
        db.one("SELECT count(*) FROM delivery_bridge.receipts", &[])?,
        json!([0])
    );
    db.exec("UPDATE delivery_bridge.control SET phase='flower'")?;
    let items = claims(1..=2, true);
    let poll = Some((200, "", items.as_str()));
    let lost = Some((200, "", TOKEN_ERROR));
    for counter in ["applied", "duplicates"] {
        // Batch refusal is atomic. Only the second lease can still be settled.
        let calls = responses(&[poll, lost, lost, ADVERTISED], |f| {
            let summary = outbound::worker_once(&db, f, "recipient", 10_000, true)?;
            assert_eq!(summary["lost_claims"], 1);
            assert_eq!(summary[counter], 2);
            Ok(())
        })?;
        assert!(calls[1].path.ends_with("/complete-batch"));
        assert!(calls[2].path.ends_with("/complete"));
        assert_eq!(calls[2].payload()["id"], "1");
        assert!(calls[3].path.ends_with("/complete"));
        assert_eq!(calls[3].payload()["id"], "2");
    }
    let unknown = Some((
        200,
        "",
        r#"{"ok":false,"code":"INVALID_VALUE","message":"the claim was taken in another history"}"#,
    ));
    responses(&[poll, unknown], |f| {
        let e = outbound::worker_once(&db, f, "recipient", 10_000, true)
            .unwrap_err()
            .downcast::<FlowerError>()?;
        assert!(e.message.contains("another history"));
        Ok(())
    })?;
    Ok(())
}

#[test]
fn worker_commits_chained_claims_within_one_page() -> Result<()> {
    let (_logs, _pg, db) = recipient("flower")?;
    // Legacy hosts do not advertise bulk completion. Return the rest of the
    // page in reverse order to force ordering within the recipient transaction.
    let first = claims(1..=1, false);
    let next = claims((2..=PAGE).rev(), false);
    let mut replies = vec![
        Some((200, "", first.as_str())),
        Some((200, "", next.as_str())),
    ];
    replies.extend(std::iter::repeat_n(
        Some((200, "", r#"{"ok":true}"#)),
        PAGE - 1,
    ));
    let calls = responses(&replies, |f| {
        let summary = outbound::worker_once(&db, f, "recipient", 10_000, true)?;
        assert_eq!(
            summary,
            json!({"claimed":PAGE,"applied":PAGE,"duplicates":0,"deferred":0})
        );
        Ok(())
    })?;
    assert!(calls[0].path.ends_with("/poll"));
    assert_eq!(calls[0].payload()["limit"], PAGE);
    assert_eq!(
        calls[1].payload()["next"],
        json!({"owner":"recipient","limit":PAGE-1,"lease_ms":10_000})
    );
    for (id, call) in calls.iter().enumerate().skip(1) {
        assert!(call.path.ends_with("/complete"));
        assert_eq!(call.payload()["id"], id.to_string());
        if id > 1 {
            assert!(call.payload().get("next").is_none());
        }
    }
    assert_eq!(
        db.one(
            "SELECT command_id,version FROM delivery_bridge.effects WHERE id='route'",
            &[]
        )?,
        json!([PAGE.to_string(), PAGE])
    );
    Ok(())
}

#[test]
fn worker_coalesces_only_after_settling_a_partial_live_batch() -> Result<()> {
    let (_logs, pg, _db) = recipient("flower")?;
    let partial = claims(1..=2, true);
    let full = claims(1..=PAGE, true);
    let stop = Some((
        403,
        "",
        r#"{"ok":false,"code":"unauthorized","message":"stop"}"#,
    ));
    let poll = Some((200, "", partial.as_str()));
    let calls = responses(
        &[
            poll,
            ADVERTISED,
            Some((200, "", full.as_str())),
            ADVERTISED,
            stop,
        ],
        |f| {
            let invalid = outbound::run_worker(&pg.dsn, f, false, 1000, 1001).unwrap_err();
            assert!(invalid.to_string().contains("coalescing"));
            let e = outbound::run_worker(&pg.dsn, f, false, 1000, 20)
                .unwrap_err()
                .downcast::<FlowerError>()?;
            assert_eq!(e.message, "stop");
            Ok(())
        },
    )?;
    for (index, count) in [(1, 2), (3, PAGE)] {
        let body = calls[index].payload();
        assert!(calls[index].path.ends_with("/complete-batch"));
        assert_eq!(body["claims"].as_array().unwrap().len(), count);
        assert!(body.get("next").is_none());
    }
    assert!(calls[2].received.duration_since(calls[1].received) >= Duration::from_millis(20));
    assert_eq!(outbound::worker_delay(PAGE, 20, 250), Duration::ZERO);
    let calls = responses(&[poll, ADVERTISED], |f| {
        outbound::run_worker(&pg.dsn, f, true, 1000, 20)?;
        Ok(())
    })?;
    assert_eq!(calls[1].payload()["next"]["limit"], PAGE - 2);
    Ok(())
}

#[test]
fn interrupted_reports_replay_the_unsettled_receipt_only() -> Result<()> {
    let (_logs, _pg, db) = recipient("flower")?;
    let first = claims(1..=2, false);
    let remaining = claims(2..=2, false);
    let calls = responses(
        &[
            Some((200, "", &first)),
            ADVERTISED,
            None,
            Some((200, "", &remaining)),
            ADVERTISED,
        ],
        |f| {
            let error = outbound::worker_once(&db, f, "recipient", 10_000, false)
                .unwrap_err()
                .downcast::<FlowerError>()?;
            assert_eq!(error.code, "transport");
            assert_eq!(
                db.one("SELECT count(*) FROM delivery_bridge.receipts", &[])?,
                json!([2])
            );
            let retry = outbound::worker_once(&db, f, "recipient", 10_000, false)?;
            assert_eq!(retry["duplicates"], 1);
            assert_eq!(retry["applied"], 0);
            Ok(())
        },
    )?;
    assert_eq!(calls[1].payload()["id"], "1");
    assert_eq!(calls[2].payload()["id"], "2");
    assert!(calls[3].path.ends_with("/poll"));
    assert_eq!(calls[4].payload()["id"], "2");
    Ok(())
}
