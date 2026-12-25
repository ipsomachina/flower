//! Commit receipts before touching leases. Retry ambiguous outcomes only
//! through a fresh poll after the lease has expired.
use super::*;
use crate::{flower::FlowerError, pg::PgError};
use std::{thread::sleep, time::Duration};
use uuid::Uuid;

pub const DEFAULT_COALESCE_MS: u64 = 20;

fn commit(db: &Pg, items: &mut [Value]) -> Result<Vec<Value>> {
    for claim in items.iter() {
        let event = &claim["payload"];
        logical::exact(event, &["adoption", "receipt"])?;
        logical::string(&event["adoption"], 256)?;
        logical::receipt(&event["receipt"])?;
    }
    items.sort_by_cached_key(|claim| {
        let r = &claim["payload"]["receipt"];
        (
            r["id"].as_str().unwrap_or_default().to_owned(),
            r["version"].as_u64(),
        )
    });
    let events = items
        .iter()
        .map(|c| c["payload"].clone())
        .collect::<Vec<_>>();
    let result = db.transaction(|db| apply_batch(db, &events))?;
    if std::env::var("FLOWER_TRANSFER_FAILPOINT").as_deref() == Ok("after_recipient_commit") {
        std::process::exit(86)
    }
    Ok(result)
}
fn lost(err: &anyhow::Error) -> bool {
    err.downcast_ref::<FlowerError>()
        .is_some_and(FlowerError::lost_claim)
}

pub fn worker_once(db: &Pg, f: &Flower, owner: &str, lease_ms: u64, chain: bool) -> Result<Value> {
    let mut claims = f.poll(QUEUE, owner, PAGE, lease_ms)?;
    let mut summary = json!({"claimed":0,"applied":0,"duplicates":0,"deferred":0});
    let mut count = 0usize;
    let mut lost_count = 0u64;
    while !claims.items.is_empty() {
        count += claims.items.len();
        ensure!(count <= PAGE, "server exceeded claim limit");
        let next = (count < PAGE && (chain || !claims.batch))
            .then(|| json!({"owner":owner,"limit":PAGE-count,"lease_ms":lease_ms}));
        let results = commit(db, &mut claims.items)?;
        for status in &results {
            let key = match text(status)? {
                "duplicate" => "duplicates",
                "applied" => "applied",
                "deferred" => "deferred",
                _ => bail!("invalid recipient status"),
            };
            summary[key] = json!(number(&summary[key])? + 1)
        }
        if claims.batch && results.len() >= 2 && results.iter().all(|s| s != "deferred") {
            let reports = claims
                .items
                .iter()
                .map(|v| json!({"id":v["id"],"token":v["token"]}))
                .collect::<Vec<_>>();
            match f.settle(QUEUE, &reports, next.as_ref(), false) {
                Ok(more) => {
                    claims = more;
                    continue;
                }
                Err(e) if lost(&e) => {} // Atomic refusal, settle remaining valid leases individually.
                Err(e) => return Err(e),
            }
        }
        let mut more = None;
        for (i, (item, result)) in claims.items.iter().zip(&results).enumerate() {
            let release = result == "deferred";
            let request = next.as_ref().filter(|_| !release && i + 1 == results.len());
            match f.settle(QUEUE, std::slice::from_ref(item), request, release) {
                Ok(response) => more = Some(response),
                Err(e) if lost(&e) => lost_count += 1,
                Err(e) => return Err(e),
            }
        }
        let Some(batch) = more else { break };
        claims = batch;
    }
    summary["claimed"] = json!(count);
    if lost_count > 0 {
        summary["lost_claims"] = json!(lost_count)
    }
    Ok(summary)
}
pub fn worker_delay(claimed: usize, coalesce_ms: u64, idle_ms: u64) -> Duration {
    Duration::from_millis(if claimed == 0 {
        idle_ms
    } else if claimed < PAGE {
        coalesce_ms
    } else {
        0
    })
}
const MAX_RETRIES: u32 = 5;

/// An interrupted poll may have leased the entire page. Re-open a session
/// after the longest of the lease, server hint and local reconnect backoff.
fn retry_delay(err: &anyhow::Error, failures: u32, possible_lease_ms: u64) -> Option<u64> {
    if failures >= MAX_RETRIES {
        return None;
    }
    let retry_ms = if let Some(remote) = err.downcast_ref::<FlowerError>() {
        remote.transient().then_some(remote.retry_ms)?
    } else {
        err.downcast_ref::<PgError>()?.transient().then_some(0)?
    };
    Some((500_u64 << failures).max(retry_ms).max(possible_lease_ms))
}

pub fn run_worker(
    dsn: &str,
    f: &Flower,
    once: bool,
    lease_ms: u64,
    coalesce_ms: u64,
) -> Result<Value> {
    ensure!(
        (1..=3_600_000).contains(&lease_ms) && coalesce_ms <= 1000,
        "invalid lease or coalescing interval"
    );
    let owner = format!("delivery-{}", Uuid::new_v4());
    if once {
        return worker_once(&Pg::session(dsn)?, f, &owner, lease_ms, true);
    }
    let mut failures = 0;
    loop {
        let mut possible_lease_ms = 0;
        let outcome = (|| -> Result<()> {
            let db = Pg::session(dsn)?;
            loop {
                possible_lease_ms = lease_ms;
                let report = worker_once(&db, f, &owner, lease_ms, coalesce_ms == 0)?;
                possible_lease_ms = 0;
                failures = 0;
                let count = number(&report["claimed"])? as usize;
                if count > 0 {
                    println!("{report}")
                }
                sleep(worker_delay(
                    count,
                    if f.batch_complete() { coalesce_ms } else { 0 },
                    250,
                ));
            }
        })();
        if let Err(e) = outcome {
            let Some(delay) = retry_delay(&e, failures, possible_lease_ms) else {
                return Err(e);
            };
            failures += 1;
            eprintln!("Reconnecting in {delay} ms after {e} (retry {failures} of {MAX_RETRIES})");
            sleep(Duration::from_millis(delay))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ambiguous_claim_waits_for_expiry_and_reconnects_are_bounded() {
        let remote = |code: &str, retry_ms| {
            FlowerError {
                code: code.into(),
                retry_ms,
                status: 0,
                message: String::new(),
                refusal: false,
            }
            .into()
        };
        assert_eq!(retry_delay(&remote("transport", 0), 0, 2000), Some(2000));
        assert_eq!(
            retry_delay(&remote("overloaded", 3000), 0, 2000),
            Some(3000)
        );
        assert_eq!(retry_delay(&remote("unauthorized", 0), 0, 2000), None);
        let pg = PgError {
            code: "08006".into(),
            detail: "connection lost".into(),
        }
        .into();
        assert_eq!(retry_delay(&pg, 0, 0), Some(500));
        assert_eq!(retry_delay(&pg, 4, 0), Some(8000));
        assert_eq!(retry_delay(&pg, 5, 0), None);
    }
}
