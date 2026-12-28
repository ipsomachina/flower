//! Slot bootstrap, continuous application and inspection of a single
//! planning publication. Only the operator session holds the transfer lock.
use crate::{
    array, extend,
    flower::{Flower, FlowerError},
    logical::{self, lsn, lsn_text},
    number,
    pg::{Pg, PgError},
    pgoutput::{Decoder, PREFIX},
    replication::Stream,
    text,
};
use anyhow::{Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};
use uuid::Uuid;

pub type Hook<'a> = dyn FnMut(&str, Value) -> Result<()> + 'a;

#[derive(Debug, thiserror::Error)]
pub enum Refusal {
    #[error("DifferentSource: {0}")]
    DifferentSource(&'static str),
    #[error("SchemaMismatch: {0}")]
    SchemaMismatch(&'static str),
    #[error("HistoryLost: {0}")]
    HistoryLost(&'static str),
    #[error("UnsafeSource: enable fsync and full_page_writes")]
    UnsafeSource,
    #[error("RebuildRequired: {0}")]
    RebuildRequired(String),
}
use Refusal::*;
impl Refusal {
    pub fn recovery(&self) -> &'static str {
        match self {
            DifferentSource(_) => "reconnect the original PostgreSQL primary and Flower deployment",
            UnsafeSource => "restore and verify durable PostgreSQL storage, then run rebuild",
            SchemaMismatch(_) => "restore the v1 source schema and run rebuild",
            _ => "run rebuild with a fresh slot snapshot on the original source history",
        }
    }
    pub fn name(&self) -> &'static str {
        match self {
            DifferentSource(_) => "DifferentSource",
            UnsafeSource => "UnsafeSource",
            SchemaMismatch(_) => "SchemaMismatch",
            HistoryLost(_) => "HistoryLost",
            RebuildRequired(_) => "RebuildRequired",
        }
    }
}

// A stopped follower releases two PostgreSQL sessions independently. Wait
// only for a busy resource. Never replay a command or suppress a SQL error.
fn handoff<T>(busy: &str, mut acquire: impl FnMut() -> Result<Option<T>>) -> Result<T> {
    for delay in [0, 1, 4, 16, 64, 128, 256, 512] {
        if delay != 0 {
            std::thread::sleep(Duration::from_millis(delay));
        }
        if let Some(value) = acquire()? {
            return Ok(value);
        }
    }
    bail!("{busy}")
}

pub fn exclusive(dsn: &str) -> Result<Pg> {
    let db = Pg::connect(dsn)?;
    handoff("another transfer operator is active", || {
        let locked = db.one("SELECT pg_try_advisory_lock(16980755,19)", &[])?;
        Ok((locked[0] == true).then_some(()))
    })?;
    db.exec("SET row_security=off")?;
    Ok(db)
}

pub fn emit_marker(db: &Pg) -> Result<String> {
    let token = Uuid::new_v4().simple().to_string();
    db.one(
        "SELECT pg_logical_emit_message(true,$1,$2::text),
            CASE WHEN current_setting('synchronous_commit')='off'
            THEN set_config('synchronous_commit','on',true) END",
        &[PREFIX, &token],
    )?;
    Ok(token)
}

#[derive(PartialEq)]
pub(crate) struct Catalog {
    db: u64,
    table: u32,
    epoch: u64,
    pub(crate) identity: String,
}
impl Catalog {
    fn sender(&self, dsn: &str) -> Result<Pg> {
        let pg = Pg::replication(dsn)?;
        let r = pg.one("IDENTIFY_SYSTEM", &[])?;
        let id: Value = serde_json::from_str(&self.identity)?;
        ensure!(
            r[0] == id["system"]
                && r[1]
                    .as_str()
                    .and_then(|v| v.parse::<u64>().ok())
                    .or(r[1].as_u64())
                    == id["timeline"].as_u64()
                && r[3] == id["database"],
            DifferentSource("SQL and replication sessions use different histories")
        );
        Ok(pg)
    }
    fn recoverable(&self, pg: &Pg, position: &Value) -> Result<Value> {
        let slot = slot_status(pg, self.db)?;
        ensure!(
            slot["invalidation_reason"].is_null(),
            HistoryLost("slot invalidated")
        );
        ensure!(
            lsn(position)? <= lsn(&slot["source_head"])?,
            HistoryLost("target checkpoint ahead of source history")
        );
        ensure!(
            !slot["confirmed"].is_null() && lsn(&slot["confirmed"])? <= lsn(position)?,
            HistoryLost("source confirmation ahead of durable target")
        );
        Ok(slot)
    }
}

fn source(db: &Pg, expected: &str) -> Result<Value> {
    let r = db.one(include_str!("sql/source.sql"), &[])?;
    ensure!(
        r[4] == false,
        DifferentSource("select the original writable PostgreSQL primary")
    );
    let id = json!({"system":r[3],"database":r[0],"database_oid":r[1],"relation_oid":r[2],
        "timeline":u32::from_str_radix(text(&r[5])?,16)?});
    if !expected.is_empty() {
        let origin: Value = serde_json::from_str(expected)
            .map_err(|_| DifferentSource("unrecognized planning history"))?;
        for key in [
            "system",
            "database",
            "database_oid",
            "timeline",
            "relation_oid",
        ] {
            ensure!(
                id[key].is_null() || origin[key] == id[key],
                DifferentSource("source system, timeline, database or relation identity changed")
            );
        }
    }
    ensure!(
        r[6] == 17 && r[7] == "UTF8",
        SchemaMismatch("requires PostgreSQL 17 and a UTF8 database")
    );
    ensure!(r[8] == true, UnsafeSource);
    ensure!(
        r[9].as_u64().is_some(),
        SchemaMismatch("set a finite max_slot_wal_keep_size")
    );
    Ok(id)
}

fn missing(e: &anyhow::Error) -> bool {
    e.downcast_ref::<PgError>()
        .is_some_and(|e| matches!(e.code.as_str(), "42P01" | "42883" | "3F000"))
}
fn catalog(db: &Pg, id: Value) -> Result<Catalog> {
    let table = id["relation_oid"]
        .as_u64()
        .ok_or(SchemaMismatch("missing route_plan"))?;
    let rows = db
        .query(include_str!("sql/catalog.sql"), &[&table.to_string()])
        .map_err(|e| {
            if missing(&e) {
                SchemaMismatch("missing delivery profile or DDL guards").into()
            } else {
                e
            }
        })?;
    let r = rows
        .first()
        .ok_or(SchemaMismatch("missing registered planning relation"))?;
    ensure!(
        r[0] == true
            && r[1]
                == json!([
                    ["id", 25, -1, true, "", true, true],
                    ["route", 25, -1, false, "", true, false],
                    ["stops", 20, -1, true, "", true, false]
                ]),
        SchemaMismatch("restore the ordinary v1 planning table, columns and primary key")
    );
    for c in [
        "((octet_length(id) >= 1) AND (octet_length(id) <= 100))",
        "(octet_length(route) <= 16384)",
    ] {
        ensure!(
            array(&r[2])?.iter().any(|v| v == c),
            SchemaMismatch("restore the id and route byte limits")
        );
    }
    ensure!(
        r[4] == true && r[5] == true,
        SchemaMismatch("restore the unfiltered publication and ALWAYS DDL guards")
    );
    // The existing generation compares source bytes exactly. Retain the v1
    // ASCII escaping, including surrogate pairs in non-ASCII database names.
    let mut identity = String::new();
    for unit in id.to_string().encode_utf16() {
        if unit < 127 {
            identity.push(unit as u8 as char)
        } else {
            identity.push_str(&format!("\\u{unit:04x}"))
        }
    }
    Ok(Catalog {
        db: number(&id["database_oid"])?,
        table: table.try_into()?,
        epoch: number(&r[3])?,
        identity,
    })
}
pub(crate) fn validate_source(db: &Pg, state: &Value) -> Result<Catalog> {
    catalog(db, source(db, text(&state["source"])?)?)
}

fn slot_status(pg: &Pg, db: u64) -> Result<Value> {
    let name = format!("flower_delivery_v1_{db}");
    let rows = pg.query(include_str!("sql/slot.sql"), &[&name])?;
    let r = rows
        .first()
        .ok_or(HistoryLost("missing replication slot"))?;
    ensure!(
        r[0] == db && r[1] == "pgoutput",
        HistoryLost("reserved slot uses a different database or plugin")
    );
    Ok(
        json!({"slot":name,"active":r[2],"invalidation_reason":r[3],"confirmed":r[4],"retained_wal_bytes":r[5],
        "wal_status":r[6],"safe_wal_bytes":r[7],"source_head":r[8]}),
    )
}

fn adoption(pg: &Pg, state: &Value) -> Result<bool> {
    let rows = pg.query(
        "SELECT phase,adoption FROM delivery_bridge.control WHERE singleton",
        &[],
    )?;
    if let Some(r) = rows.first() {
        if r[0] == "postgres" && state["authority"] == "postgres" {
            return Ok(false);
        }
        if matches!(r[0].as_str(), Some("adopting" | "flower" | "exiting"))
            && r[1].as_str().is_some_and(|s| !s.is_empty())
        {
            if r[1] == state["adoption"] {
                return Ok(false);
            }
            if r[0] == "adopting"
                && state["authority"] == "postgres"
                && state["adoption"] == ""
                && r[1] == state["generation"]
            {
                return Ok(true);
            }
        }
    }
    bail!(DifferentSource(
        "authority does not identify this Flower installation"
    ))
}
fn bound(pg: &Pg, state: &Value) -> Result<(Catalog, bool)> {
    let id = source(pg, text(&state["source"])?)?;
    let legacy = adoption(pg, state).map_err(|e| {
        if missing(&e) {
            DifferentSource("missing authority record").into()
        } else {
            e
        }
    })?;
    Ok((catalog(pg, id)?, legacy))
}
fn verify(pg: &Pg, state: &Value) -> Result<(Catalog, Value)> {
    let (catalog, _) = bound(pg, state)?;
    ensure!(
        text(&state["generation"])?.split('-').next() == Some(&catalog.epoch.to_string()),
        SchemaMismatch("schema or publication changed since snapshot")
    );
    let slot = catalog.recoverable(pg, &state["position"])?;
    Ok((catalog, slot))
}

fn observation(pg: &Pg, state: &Value) -> Result<Value> {
    let s = source(pg, logical::string(&state["source"], 4096)?)?;
    number(&s["relation_oid"])?;
    let mut slot = slot_status(pg, number(&s["database_oid"])?)?;
    slot["unconfirmed_wal_bytes"] = if slot["confirmed"].is_null() {
        Value::Null
    } else {
        json!(lsn(&slot["source_head"])?.saturating_sub(lsn(&slot["confirmed"])?))
    };
    Ok(slot)
}
fn inspect(pg: &Pg, f: &Flower) -> Result<Value> {
    let locked = pg.one("SELECT pg_try_advisory_lock_shared(16980755,19)", &[])?[0] == true;
    let state = f.status()?;
    let report = |phase: &str, action: &str| {
        extend(
            state.clone(),
            json!({"transfer_state":phase,"recovery":action,"current":false}),
        )
    };
    if !locked {
        return Ok(extend(
            report(
                "busy",
                "monitor source_observation and stop the follower before another operator command",
            ),
            json!({"source_observation":observation(pg,&state).ok()}),
        ));
    }
    if state["authority"] == "retired" {
        return Ok(report("retired", "finish cutover and slot cleanup"));
    }
    if state["authority"] == "fenced" {
        return Ok(report("fenced", "resume cutover at frozen boundary"));
    }
    if state["phase"] == "empty" {
        match adoption(pg, &state) {
            Err(e) if missing(&e) => return Ok(report("unconfigured", "run outbound setup")),
            other => {
                other?;
            }
        }
        let slots = pg.query(
            "SELECT slot_name FROM pg_replication_slots WHERE slot_name='flower_delivery_v1_' ||
             (SELECT oid::text FROM pg_database WHERE datname=current_database())",
            &[],
        )?;
        if let Some(slot) = slots.first() {
            return Ok(extend(
                report(
                    "orphan_slot",
                    "verify the reserved slot is unused, then run rebuild",
                ),
                json!({"slot":slot[0]}),
            ));
        }
        return Ok(report("empty", "run bootstrap"));
    }
    let (_, slot) = verify(pg, &state)?;
    let phase = text(&state["phase"])?;
    let action = match phase {
        "pruning" | "copy" | "invalid" => "run rebuild",
        _ => "run resume",
    };
    let lag = lsn(&slot["source_head"])? - lsn(&state["position"])?;
    Ok(extend(
        extend(report(phase, action), slot),
        json!({"current":phase=="current","lag_bytes":lag}),
    ))
}
pub fn status(dsn: &str, f: &Flower) -> Result<Value> {
    match Pg::connect(dsn).and_then(|db| inspect(&db, f)) {
        Err(e) => {
            let (phase, recovery) = if let Some(r) = e.downcast_ref::<Refusal>() {
                (r.name(), r.recovery())
            } else if e.is::<PgError>() {
                (
                    "Interrupted",
                    "restore connectivity and inspect status before resuming",
                )
            } else {
                return Err(e);
            };
            Ok(extend(
                f.status()?,
                json!({"current":false,"transfer_state":phase,"recovery":recovery,"detail":e.to_string()}),
            ))
        }
        ok => ok,
    }
}
fn invalidate(f: &Flower, state: &Value, reason: &str) -> Result<()> {
    if !matches!(state["phase"].as_str(), Some("empty" | "invalid"))
        && !matches!(state["authority"].as_str(), Some("fenced" | "retired"))
    {
        f.mutate(
            "invalidate",
            json!({"generation":state["generation"],"reason":reason}),
        )?;
    }
    Ok(())
}

pub fn bootstrap(dsn: &str, f: &Flower, rebuild: bool, hook: &mut Hook<'_>) -> Result<Value> {
    let owner = exclusive(dsn)?;
    let old = f.status()?;
    ensure!(
        old["phase"] == "empty" || rebuild,
        "generation exists, run resume or explicitly run rebuild"
    );
    ensure!(
        !matches!(old["authority"].as_str(), Some("fenced" | "retired")),
        "handoff fenced, resume cutover"
    );
    let (catalog, legacy) = match bound(&owner, &old) {
        Err(e)
            if matches!(
                e.downcast_ref::<Refusal>(),
                Some(SchemaMismatch(_) | UnsafeSource)
            ) =>
        {
            invalidate(f, &old, &e.to_string())?;
            return Err(e);
        }
        other => other?,
    };
    let sender = catalog.sender(dsn)?;
    let slot = format!("flower_delivery_v1_{}", catalog.db);
    let prior = owner.query(
        "SELECT datoid,plugin,active FROM pg_replication_slots WHERE slot_name=$1",
        &[&slot],
    )?;
    if let Some(row) = prior.first() {
        ensure!(
            rebuild,
            HistoryLost("reserved slot already exists, verify owner before rebuild")
        );
        ensure!(
            *row == json!([catalog.db, "pgoutput", false]),
            "reserved slot belongs to another database, plugin or reader"
        );
    }
    if legacy {
        f.mutate(
            "import_receipts",
            json!({"generation":old["generation"],"adoption":old["generation"],"receipts":[]}),
        )?;
    }
    invalidate(f, &old, "starting a fresh generation")?;
    if !prior.is_empty() {
        owner.query("SELECT pg_drop_replication_slot($1)", &[&slot])?;
    }
    // Slot creation can wait for an older transaction. Acquire the table lock
    // only after importing the returned snapshot in a different SQL session.
    let exported = sender.one(
        &format!("CREATE_REPLICATION_SLOT {slot} LOGICAL pgoutput (SNAPSHOT 'export')"),
        &[],
    )?;
    let point = &exported[1];
    hook("snapshot_exported", json!({"position":point}))?;
    let generation = format!("{}-{}", catalog.epoch, Uuid::new_v4().simple());
    let copy = Pg::session(dsn)?;
    copy.snapshot(text(&exported[2])?)?;
    copy.exec("LOCK TABLE ONLY public.route_plan IN ACCESS SHARE MODE")?;
    ensure!(
        validate_source(&copy, &json!({"source":catalog.identity}))? == catalog,
        SchemaMismatch("schema changed across snapshot acquisition")
    );
    drop(sender);
    f.mutate(
        "begin",
        json!({
            "previous": old["generation"], "generation": generation,
            "source": catalog.identity, "snapshot": point
        }),
    )?;
    while f.mutate("prune", json!({"generation":generation,"limit":64}))? == true {}
    let start = Instant::now();
    let (mut count, mut bytes, mut batches, mut peak) = (0usize, 0usize, 0usize, 0usize);
    copy.exec("DECLARE plans CURSOR FOR SELECT id,route,stops::text FROM ONLY public.route_plan ORDER BY id COLLATE \"C\"")?;
    loop {
        let rows = copy.query("FETCH 32 FROM plans", &[])?;
        if rows.is_empty() {
            break;
        }
        let mut batch = vec![];
        let mut size = 0;
        for (i, row) in rows.iter().enumerate() {
            let n = array(row)?
                .iter()
                .filter_map(Value::as_str)
                .map(str::len)
                .sum::<usize>();
            let mut flush = |batch: &mut Vec<Value>, size: usize| -> Result<()> {
                f.mutate("copy", json!({"generation":generation,"rows":batch}))?;
                count += batch.len();
                bytes += size;
                batches += 1;
                peak = peak.max(size);
                hook(
                    "copy_batch",
                    json!({"batches":batches,"last_id":batch[batch.len()-1]["id"]}),
                )?;
                batch.clear();
                Ok(())
            };
            if size + n > 96 * 1024 {
                flush(&mut batch, size)?;
                size = 0
            }
            batch.push(json!({"id":row[0],"route":row[1],"stops":row[2]}));
            size += n;
            if i + 1 == rows.len() {
                flush(&mut batch, size)?
            }
        }
    }
    copy.exec("COMMIT")?;
    f.mutate("copied", json!({"generation":generation}))?;
    let elapsed = start.elapsed().as_secs_f64();
    let result = catch_up(dsn, f, &owner, None, hook, None, || {})?;
    Ok(extend(
        result,
        json!({"snapshot":point,"copy_rows":count,"copy_seconds":elapsed,"copy_rows_per_second":count as f64/elapsed,
        "copy_batches":batches,"peak_copy_batch_payload_bytes":peak,"staged_plan_field_bytes":bytes}),
    ))
}

pub fn resume(dsn: &str, f: &Flower, hook: &mut Hook<'_>) -> Result<Value> {
    catch_up(dsn, f, &exclusive(dsn)?, None, hook, None, || {})
}
pub fn resume_to_marker(
    dsn: &str,
    f: &Flower,
    owner: &Pg,
    marker: Option<String>,
) -> Result<Value> {
    catch_up(dsn, f, owner, marker, &mut |_, _| Ok(()), None, || {})
}
pub fn follow(dsn: &str, f: &Flower, stop: &AtomicBool, ready: impl FnOnce()) -> Result<Value> {
    catch_up(
        dsn,
        f,
        &exclusive(dsn)?,
        None,
        &mut |_, _| Ok(()),
        Some(stop),
        ready,
    )
}

fn catch_up(
    dsn: &str,
    f: &Flower,
    owner: &Pg,
    mut marker: Option<String>,
    hook: &mut Hook<'_>,
    stop: Option<&AtomicBool>,
    ready: impl FnOnce(),
) -> Result<Value> {
    let mut state = f.status()?;
    ensure!(
        matches!(state["phase"].as_str(), Some("catchup" | "current")),
        "run rebuild before resuming"
    );
    ensure!(
        !matches!(state["authority"].as_str(), Some("fenced" | "retired")),
        "handoff fenced, resume cutover"
    );
    let generation = text(&state["generation"])?.to_owned();
    let (mut transactions, mut changes, mut replayed, mut peak) = (0u64, 0usize, 0u64, 0usize);
    let mut observed = None;
    let start = Instant::now();
    let result = (|| -> Result<Value> {
        // The advisory lock may be free before the previous WAL sender
        // exits. Verify the source and confirmed position again after a wait.
        let (catalog, slot) = handoff("replication slot still has an active reader", || {
            let (catalog, slot) = verify(owner, &state)?;
            Ok((slot["active"] == false).then_some((catalog, slot)))
        })?;
        let sender = catalog.sender(dsn)?;
        if marker.is_none() && (stop.is_none() || state["phase"] == "catchup") {
            marker = Some(emit_marker(owner)?)
        }
        hook("before_start", slot.clone())?;
        let mut decoder = Decoder::new(catalog.table, marker);
        let mut stream = Stream::start(sender, catalog.db, lsn(&slot["confirmed"])?)?;
        // START_REPLICATION may have skipped to a concurrently advanced
        // confirmation. Recheck while this sender owns the slot.
        let slot = catalog.recoverable(owner, &state["position"])?;
        let lag = lsn(&slot["source_head"])? - lsn(&state["position"])?;
        let mut deadline = Instant::now() + Duration::from_secs(60);
        let mut next = Instant::now() + Duration::from_secs(1);
        ready();
        while !stop.is_some_and(|s| s.load(Ordering::Relaxed)) {
            if stop.is_some() && Instant::now() >= next {
                let (_, current) = verify(owner, &state)?;
                if decoder.marker.is_none()
                    && lsn(&current["source_head"])? - lsn(&state["position"])? >= 64 * 1024
                {
                    decoder.marker = Some(emit_marker(owner)?);
                    deadline = Instant::now() + Duration::from_secs(60);
                }
                next = Instant::now() + Duration::from_secs(1);
            }
            let Some(frame) = stream.read()? else {
                ensure!(
                    decoder.marker.is_none() || Instant::now() < deadline,
                    "marker timeout, retry resume"
                );
                continue;
            };
            deadline = Instant::now() + Duration::from_secs(60);
            let Some(tx) = decoder.feed(&frame[25..]).map_err(|e| {
                if e.is::<crate::pgoutput::PlanningDdl>() {
                    SchemaMismatch("planning DDL committed")
                } else {
                    RebuildRequired(e.to_string())
                }
            })?
            else {
                continue;
            };
            peak = peak.max(tx.bytes);
            let position = lsn_text(tx.end);
            let previous = lsn(&state["position"])?;
            if tx.at_marker {
                ensure!(
                    validate_source(owner, &state)? == catalog,
                    SchemaMismatch("planning DDL crossed marker")
                );
                ensure!(
                    tx.end > previous || (tx.end == previous && state["phase"] != "catchup"),
                    "marker precedes target"
                );
            }
            if tx.end > previous {
                let info = json!({"previous":state["position"],"position":position,"changes":tx.changes.len()});
                hook("before_apply", info.clone())?;
                if let Some(dir) =
                    std::env::var_os("DELIVERY_ARCHIVE_DIR").filter(|d| !d.is_empty())
                {
                    let path = Path::new(&dir)
                        .join(format!("{generation}-{}.jsonl", position.replace('/', "-")));
                    let mut to = state.clone();
                    to["position"] = json!(position);
                    logical::transaction(&path, &to, &state["position"], &tx.changes)?;
                }
                let op = if tx.at_marker && state["phase"] == "catchup" {
                    "publish"
                } else {
                    "apply"
                };
                let args = json!({
                    "generation": generation, "previous": state["position"],
                    "position": position, "changes": tx.changes
                });
                f.mutate(op, args).map_err(|e| {
                    let refused = e.downcast_ref::<FlowerError>().is_some_and(|e| {
                        matches!(
                            e.code.as_str(),
                            "DIVERGED" | "UNSUPPORTED_VALUE" | "INVALID_CHANGE"
                        )
                    });
                    if refused {
                        RebuildRequired(e.to_string()).into()
                    } else {
                        e
                    }
                })?;
                state["position"] = json!(position);
                transactions += 1;
                changes += tx.changes.len();
                hook("after_apply", info)?;
            } else {
                replayed += 1
            }
            stream.feedback(tx.end)?;
            if tx.at_marker {
                observed = decoder.marker.take();
                if stop.is_none() {
                    break;
                }
                state["phase"] = json!("current");
            }
        }
        let elapsed = start.elapsed().as_secs_f64();
        Ok(json!({
            "generation": generation, "position": state["position"], "marker": observed,
            "changes": changes, "transactions": transactions, "replayed_transactions": replayed,
            "seconds": elapsed, "changes_per_second": changes as f64/elapsed, "lag_before_bytes":lag,
            "peak_transaction_payload_bytes": peak, "retained_wal_bytes_at_start": slot["retained_wal_bytes"]
        }))
    })();
    if let Err(e) = &result
        && matches!(
            e.downcast_ref::<Refusal>(),
            Some(SchemaMismatch(_) | HistoryLost(_) | UnsafeSource | RebuildRequired(_))
        )
    {
        invalidate(f, &state, &e.to_string())?;
    }
    result
}

pub fn cleanup(db: &Pg, f: &Flower) -> Result<Value> {
    let state = f.status()?;
    ensure!(
        state["authority"] == "retired",
        "cleanup requires retired authority"
    );
    let id = source(db, text(&state["source"])?)?;
    let gate = db.one(
        "SELECT phase,proof FROM delivery_bridge.control WHERE singleton",
        &[],
    )?;
    ensure!(
        gate[0] == "postgres_exit"
            && gate[1]["generation"] == state["generation"]
            && gate[1]["position"] == state["position"],
        HistoryLost("install matching retired boundary first")
    );
    let slot = format!("flower_delivery_v1_{}", id["database_oid"]);
    let rows=db.query("SELECT datoid,plugin,active,confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=$1",&[&slot])?;
    if let Some(row) = rows.first() {
        ensure!(
            row[0] == id["database_oid"]
                && row[1] == "pgoutput"
                && row[2] == false
                && (row[3].is_null() || lsn(&row[3])? <= lsn(&state["position"])?),
            HistoryLost("reserved slot reassigned or active")
        );
        db.query("SELECT pg_drop_replication_slot($1)", &[&slot])?;
    }
    Ok(json!({"slot":slot,"removed":!rows.is_empty()}))
}
