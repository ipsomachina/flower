//! PostgreSQL delivery authority and handback. Re-read each committed
//! cross-store gate before proceeding to the next irreversible step.
use crate::{array, extend, flower::Flower, inbound, logical, number, pg::Pg, text};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{path::Path, time::Instant};

mod worker;
pub use worker::{DEFAULT_COALESCE_MS, run_worker, worker_delay, worker_once};
pub const PAGE: usize = 64;
pub(crate) const QUEUE: &str = "delivery_events";

fn check_storage(db: &Pg) -> Result<()> {
    let receipt = &["command_id:text!/C", "id:text!/C", "version:integer!"];
    let effect = &["id:text!/C", "command_id:text!", "version:integer!"];
    logical::check_tables(
        db,
        &[
            (
                "delivery_bridge.control",
                &[
                    "singleton:boolean!",
                    "phase:text!",
                    "proof:jsonb",
                    "slot_released:boolean!",
                    "fenced_at:timestamp with time zone",
                    "opened_at:timestamp with time zone",
                    "adoption:text",
                ],
                &["singleton"],
            ),
            (
                "delivery_bridge.receipts",
                receipt,
                &["command_id", "id,version"],
            ),
            (
                "delivery_exit.receipts",
                receipt,
                &["command_id", "id,version"],
            ),
            ("delivery_bridge.effects", effect, &["id"]),
            ("delivery_exit.effects", effect, &["id"]),
            (
                "delivery_exit.route_plan",
                &["id:text!/C", "route:text", "stops:bigint!"],
                &["id"],
            ),
        ],
    )
}
pub fn setup(dsn: &str) -> Result<Value> {
    Pg::session(dsn)?.transaction(|db| {
        db.exec(include_str!("../../setup.sql"))?;
        db.exec(include_str!("../../inbound_schema.sql"))?;
        check_storage(db)?;
        Ok(json!({"setup":"ready"}))
    })
}
fn read_control(db: &Pg) -> Result<Value> {
    let row=db.one("SELECT phase,adoption,proof,slot_released,EXTRACT(epoch FROM opened_at-fenced_at)::float8
        FROM delivery_bridge.control WHERE singleton",&[]).context("recover the original delivery authority record")?;
    Ok(
        json!({"phase":row[0],"adoption":row[1],"proof":row[2],"slot_released":row[3],"interruption_seconds":row[4]}),
    )
}
pub fn control(dsn: &str) -> Result<Value> {
    read_control(&Pg::session(dsn)?)
}

fn transaction<T>(dsn: &str, state: &Value, action: impl FnOnce(&Pg) -> Result<T>) -> Result<T> {
    Pg::session(dsn)?.transaction(|db| {
        inbound::validate_source(db, state)?;
        action(db)
    })
}
fn committed(
    dsn: &str,
    state: &Value,
    phase: &str,
    adoption: &Value,
    proof: Option<&Value>,
) -> Result<()> {
    let gate = transaction(dsn, state, read_control)?;
    ensure!(
        gate["phase"] == phase
            && gate["adoption"] == *adoption
            && proof.is_none_or(|p| gate["proof"] == *p),
        "PostgreSQL did not reach phase {phase} for this adoption"
    );
    Ok(())
}
pub fn pg_deliver(dsn: &str, command: &str, id: &str) -> Result<Value> {
    logical::string(&json!(command), 256)?;
    logical::string(&json!(id), 100)?;
    let row = Pg::session(dsn)?.one("SELECT * FROM delivery_bridge.mark($1,$2)", &[command, id])?;
    Ok(json!({"command_id":row[0],"id":row[1],"version":row[2]}))
}
fn require_adoption(state: &Value, adoption: &Value) -> Result<()> {
    ensure!(
        adoption.as_str().is_some_and(|s| !s.is_empty()) && state["adoption"] == *adoption,
        "Flower and PostgreSQL have different adoption identities"
    );
    Ok(())
}
pub fn adopt(dsn: &str, f: &Flower) -> Result<Value> {
    adopt_with_hook(dsn, f, || Ok(()))
}
pub fn adopt_with_hook(
    dsn: &str,
    f: &Flower,
    after_enable: impl FnOnce() -> Result<()>,
) -> Result<Value> {
    let owner = inbound::exclusive(dsn)?;
    let state = f.status()?;
    ensure!(
        state["phase"] == "current",
        "bootstrap or rebuild a complete planning generation before adoption"
    );
    inbound::validate_source(&owner, &state)?;
    check_storage(&owner)?;
    let gate = read_control(&owner)?;
    let phase = text(&gate["phase"])?;
    let mut adoption = &gate["adoption"];
    if phase == "flower" && state["authority"] == "flower" {
        require_adoption(&state, adoption)?;
        return Ok(json!({"phase":"flower"}));
    }
    ensure!(
        matches!(phase, "postgres" | "adopting"),
        "cannot adopt in phase {phase}"
    );
    ensure!(
        phase != "postgres" || state["authority"] == "postgres",
        "endpoints disagree on authority"
    );
    if state["authority"] == "postgres" {
        let prepared = text(&state["adoption"])?;
        let binding = if prepared.is_empty() {
            &state["generation"]
        } else {
            &state["adoption"]
        };
        if phase == "postgres" {
            ensure!(
                state["serial"] == 0 && adoption.is_null(),
                "unexpected prior ledger or adoption"
            );
            adoption = binding
        } else {
            ensure!(
                binding == adoption,
                "cannot resume adoption with a different Flower target"
            )
        }
        let identity = logical::string(adoption, 256)?;
        inbound::resume_to_marker(dsn, f, &owner, None)?;
        if prepared.is_empty() {
            f.mutate(
                "import_receipts",
                json!({"generation":state["generation"],"adoption":adoption,"receipts":[]}),
            )?;
        }
        if phase == "postgres" {
            transaction(dsn, &state, |db| {
                let changed = db.execute(
                    "UPDATE delivery_bridge.control SET phase='adopting',adoption=$1
                     WHERE phase='postgres'",
                    &[identity],
                )?;
                ensure!(changed == 1, "authority changed during adoption");
                Ok(())
            })?;
            committed(dsn, &state, "adopting", adoption, None)?;
        }
        let mut after = json!(["", 0]);
        let mut count = 0usize;
        loop {
            let rows = owner.query(
                "SELECT id,version,command_id FROM delivery_bridge.receipts
                 WHERE (id,version)>($1,$2) ORDER BY id,version LIMIT 64",
                &[text(&after[0])?, &after[1].to_string()],
            )?;
            let Some(last) = rows.last() else { break };
            after = json!([last[0], last[1]]);
            let receipts = rows
                .iter()
                .map(|r| json!({"id":r[0],"version":r[1],"command_id":r[2]}))
                .collect::<Vec<_>>();
            f.mutate(
                "import_receipts",
                json!({"generation":state["generation"],"adoption":adoption,"receipts":receipts}),
            )?;
            count += rows.len();
        }
        ensure!(
            f.status()?["serial"] == count,
            "imported ledger differs from PostgreSQL"
        );
        f.mutate(
            "enable",
            json!({"generation":state["generation"],"epoch":state["epoch"],"adoption":adoption}),
        )?;
        after_enable()?;
    } else {
        ensure!(state["authority"] == "flower", "Flower authority is closed");
        require_adoption(&state, adoption)?;
    }
    transaction(dsn, &state, |db| {
        let changed = db.execute(
            "UPDATE delivery_bridge.control SET phase='flower'
             WHERE phase='adopting' AND adoption=$1",
            &[text(adoption)?],
        )?;
        ensure!(changed == 1, "authority changed during adoption");
        Ok(())
    })?;
    committed(dsn, &state, "flower", adoption, None)?;
    Ok(json!({"phase":"flower"}))
}

fn apply_batch(db: &Pg, events: &[Value]) -> Result<Vec<Value>> {
    let rows = db.query(
        "SELECT delivery_bridge.apply_event(e->>'adoption', e->'receipt'->>'command_id',
        e->'receipt'->>'id',(e->'receipt'->>'version')::integer)
        FROM jsonb_array_elements($1::jsonb) WITH ORDINALITY AS batch(e,n) ORDER BY n",
        &[&json!(events).to_string()],
    )?;
    ensure!(
        rows.len() == events.len(),
        "recipient returned incomplete batch"
    );
    Ok(rows.into_iter().map(|mut r| r[0].take()).collect())
}

pub fn pages(
    f: &Flower,
    state: &Value,
    name: &str,
    mut visit: impl FnMut(&Value) -> Result<()>,
) -> Result<()> {
    let mut args = json!({
        "generation":state["generation"], "position":state["position"],
        "serial": state["serial"], "after": null, "limit": PAGE
    });
    loop {
        let page = f.query(name, args.clone())?;
        for entry in array(&page["items"])? {
            visit(entry)?
        }
        let cursor = page.get("next").context("missing export cursor")?;
        if cursor.is_null() {
            return Ok(());
        }
        ensure!(*cursor != args["after"], "export cursor did not advance");
        args["after"] = cursor.clone();
    }
}
pub fn export(f: &Flower, path: &Path, state: &Value) -> Result<String> {
    logical::snapshot(path, state, |writer| {
        pages(f, state, "rows", |row| writer.row(row))?;
        pages(f, state, "receipts", |row| writer.receipt(row))
    })
}
pub fn hash_plans(db: &Pg, table: &str) -> Result<Value> {
    ensure!(
        matches!(
            table,
            "public.route_plan" | "delivery_stage.plans" | "delivery_exit.route_plan"
        ),
        "unknown planning table"
    );
    db.exec(&format!("DECLARE domain_hash CURSOR FOR SELECT id,route,stops::text FROM {table} ORDER BY id COLLATE \"C\""))?;
    let mut digest = Sha256::new();
    let mut count = 0u64;
    loop {
        let rows = db.query("FETCH 64 FROM domain_hash", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            digest.update(logical::record(&row)?);
            count += 1;
        }
    }
    db.exec("CLOSE domain_hash")?;
    Ok(json!({"rows":count,"sha256":format!("{:x}",digest.finalize())}))
}

fn reference(dsn: &str, f: &Flower, owner: &Pg) -> Result<Value> {
    let reader = Pg::session(dsn)?;
    let marker = Pg::session(dsn)?.transaction(|db| {
        db.exec("LOCK TABLE public.route_plan IN SHARE MODE")?;
        let snap = db.one("SELECT pg_export_snapshot()", &[])?;
        reader.snapshot(text(&snap[0])?)?;
        reader
            .exec("LOCK TABLE ONLY public.route_plan IN ACCESS SHARE MODE NOWAIT")
            .context("planning DDL queued during snapshot capture, retry after completion")?;
        inbound::emit_marker(db)
    })?;
    let expected = hash_plans(&reader, "public.route_plan")?;
    reader.exec("COMMIT")?;
    let caught = inbound::resume_to_marker(dsn, f, owner, Some(marker.clone()))?;
    Ok(extend(
        expected,
        json!({"marker":marker,"position":caught["position"],"generation":caught["generation"]}),
    ))
}

fn verify_stage(db: &Pg, state: &Value, digest: &str) -> Result<()> {
    db.exec("SELECT pg_advisory_xact_lock(800719,2)")?;
    let r = db.one(
        "SELECT boundary,serial,digest FROM delivery_stage.control WHERE ready",
        &[],
    )?;
    ensure!(
        r == json!([logical::boundary(state)?, state["serial"], digest]),
        "imported generation differs from frozen boundary"
    );
    Ok(())
}
fn compare_plans(dsn: &str, state: &Value, proof: &Value, digest: &str) -> Result<Value> {
    Pg::session(dsn)?.transaction(|db| {
        verify_stage(db, state, digest)?;
        let actual = hash_plans(db, "delivery_stage.plans")?;
        ensure!(
            actual["rows"] == proof["rows"] && actual["sha256"] == proof["sha256"],
            "planning keys or values differ at {}",
            state["position"]
        );
        Ok(actual)
    })
}

fn verify_decisions(db: &Pg, schema: &str) -> Result<()> {
    for (table, selection) in [
        (
            "receipts",
            "SELECT command_id,id,version FROM delivery_stage.receipts",
        ),
        (
            "effects",
            "SELECT DISTINCT ON (id) command_id,id,version FROM delivery_stage.receipts ORDER BY id DESC,version DESC",
        ),
    ] {
        let sql = format!(
            "SELECT 1 FROM (
            SELECT v.*,1 AS copies FROM ({selection}) v
            UNION ALL SELECT command_id,id,version,-1 FROM {schema}.{table}
            ) differences GROUP BY command_id,id,version HAVING sum(copies)<>0 LIMIT 1"
        );
        ensure!(
            db.query(&sql, &[])?.is_empty(),
            "{schema}.{table} differs from frozen decisions"
        );
    }
    Ok(())
}

fn reconcile_frozen(dsn: &str, state: &Value, proof: &Value, digest: &str) -> Result<usize> {
    compare_plans(dsn, state, proof, digest)?;
    let mut after = json!(["", 0]);
    let mut count = 0;
    let conn = Pg::session(dsn)?;
    loop {
        let finished = conn.transaction(|db| {
            verify_stage(db, state, digest)?;
            let missing = db.query(
                include_str!("sql/missing.sql"),
                &[text(&after[0])?, &after[1].to_string()],
            )?;
            let Some(last) = missing.last() else {
                return Ok(true);
            };
            let events = missing
                .iter()
                .map(|r| {
                    json!({
                        "adoption": state["adoption"],
                        "receipt": {"command_id": r[0], "id": r[1], "version": r[2]}
                    })
                })
                .collect::<Vec<_>>();
            for status in apply_batch(db, &events)? {
                match text(&status)? {
                    "applied" => count += 1,
                    "duplicate" => {}
                    _ => bail!("cannot reconcile a missing predecessor"),
                }
            }
            after = json!([last[1], last[2]]);
            Ok(false)
        })?;
        if finished {
            break;
        }
    }
    transaction(dsn, state, |db| {
        verify_stage(db, state, digest)?;
        let gate = db.one(
            "SELECT phase FROM delivery_bridge.control WHERE singleton FOR UPDATE",
            &[],
        )?;
        ensure!(
            matches!(gate[0].as_str(), Some("exiting" | "verified")),
            "cannot verify receipts at this phase"
        );
        verify_decisions(db, "delivery_bridge")?;
        db.exec("UPDATE delivery_bridge.control SET phase='verified' WHERE phase='exiting'")
    })?;
    Ok(count)
}

fn install(
    dsn: &str,
    state: &Value,
    digest: &str,
    before_lock: impl FnOnce(&Pg) -> Result<()>,
) -> Result<Value> {
    Pg::session(dsn)?.transaction(|db| {
        db.exec("SET CONSTRAINTS ALL IMMEDIATE")?;
        let source = inbound::validate_source(db, state)?;
        verify_stage(db, state, digest)?;
        let expected = db.one(
            "SELECT adoption,proof,slot_released,fenced_at FROM delivery_bridge.control
             WHERE singleton AND phase='verified'",
            &[],
        )?;
        db.exec(
            "LOCK TABLE delivery_exit.route_plan,delivery_exit.receipts,delivery_exit.effects
                 IN ACCESS EXCLUSIVE MODE",
        )?;
        check_storage(db)?;
        db.exec(include_str!("sql/install.sql"))?;
        // A planner can still commit while the private exit tables are built.
        // Lock, recheck and merge under a fresh READ COMMITTED snapshot.
        before_lock(db)?;
        db.exec("LOCK TABLE public.route_plan IN SHARE ROW EXCLUSIVE MODE")?;
        ensure!(
            inbound::validate_source(db, state)? == source,
            "planning schema changed during exit"
        );
        let mirrors = db.one(include_str!("sql/mirrors.sql"), &[])?;
        ensure!(
            mirrors[0] == 2,
            "restore both ALWAYS planning mirror triggers"
        );
        let gate = db.one(
            "SELECT phase FROM delivery_bridge.control WHERE singleton FOR UPDATE",
            &[],
        )?;
        ensure!(gate[0] == "verified", "exit requires verified recipient");
        let delta = db.one(
            "SELECT removed,changed FROM delivery_bridge.merge_exit_plans()",
            &[],
        )?;
        let opened = db.execute(
            "UPDATE delivery_bridge.control SET phase='postgres_exit',opened_at=clock_timestamp()
             WHERE singleton AND phase='verified'",
            &[],
        )?;
        ensure!(opened == 1, "authority did not open");
        let installed = db.one(
            "SELECT adoption,proof,slot_released,fenced_at FROM delivery_bridge.control
             WHERE singleton AND phase='postgres_exit' AND opened_at IS NOT NULL",
            &[],
        )?;
        ensure!(installed == expected, "authority record changed");
        let diff = db.query(
            "SELECT 1 FROM public.route_plan p FULL JOIN delivery_exit.route_plan e USING(id)
             WHERE (p.id,p.route,p.stops) IS DISTINCT FROM (e.id,e.route,e.stops) LIMIT 1",
            &[],
        )?;
        ensure!(
            diff.is_empty(),
            "final PostgreSQL plans diverge from live planning"
        );
        verify_decisions(db, "delivery_exit")?;
        Ok(json!({"live_plans_removed": delta[0], "live_plans_updated_or_added": delta[1]}))
    })
}

fn release_slot(owner: &Pg, f: &Flower) -> Result<()> {
    inbound::cleanup(owner, f)?;
    // The session that inspected and dropped this slot also records its release.
    let released = owner.execute(
        "UPDATE delivery_bridge.control SET slot_released=true WHERE phase='postgres_exit'
         RETURNING CASE WHEN current_setting('synchronous_commit')='off'
                        THEN set_config('synchronous_commit','on',true) END",
        &[],
    )?;
    ensure!(released == 1, "authority changed during cleanup");
    Ok(())
}

pub fn cutover(
    dsn: &str,
    f: &Flower,
    path: &Path,
    after_fence: impl FnOnce() -> Result<()>,
) -> Result<Value> {
    let owner = inbound::exclusive(dsn)?;
    let gate = read_control(&owner)?;
    if gate["phase"] == "postgres_exit" {
        if gate["slot_released"] != true {
            release_slot(&owner, f)?
        }
        return read_control(&owner);
    }
    ensure!(
        matches!(
            gate["phase"].as_str(),
            Some("flower" | "exiting" | "verified")
        ),
        "cannot cut over from {}",
        gate["phase"]
    );
    let mut state = f.status()?;
    inbound::validate_source(&owner, &state)?;
    check_storage(&owner)?;
    let adoption = &gate["adoption"];
    require_adoption(&state, adoption)?;
    let mut proof = gate["proof"].clone();
    if state["authority"] == "flower" {
        proof = reference(dsn, f, &owner)?;
        transaction(dsn, &state, |db| {
            let changed = db.execute(
                "UPDATE delivery_bridge.control SET phase='exiting',proof=$1,fenced_at=clock_timestamp()
                 WHERE phase IN ('flower','exiting') AND adoption=$2",
                &[&proof.to_string(), text(adoption)?],
            )?;
            ensure!(changed == 1, "authority changed during cutover");
            Ok(())
        })?;
        committed(dsn, &state, "exiting", adoption, Some(&proof))?;
        f.mutate("fence",json!({"generation":proof["generation"],"position":proof["position"],"epoch":state["epoch"]}))?;
        state = f.status()?;
    }
    ensure!(
        matches!(state["authority"].as_str(), Some("fenced" | "retired"))
            && proof["generation"] == state["generation"]
            && proof["position"] == state["position"],
        "frozen generation and independent planning proof must match"
    );
    after_fence()?;
    let start = Instant::now();
    let digest = export(f, path, &state)?;
    let loaded = logical::load(dsn, path)?;
    ensure!(loaded["sha256"] == digest, "artifact changed after export");
    let outstanding = reconcile_frozen(dsn, &state, &proof, &digest)?;
    let elapsed = start.elapsed().as_secs_f64();
    committed(dsn, &state, "verified", adoption, Some(&proof))?;
    if state["authority"] == "fenced" {
        f.mutate(
            "retire",
            json!({"epoch":state["epoch"],"generation":state["generation"]}),
        )?;
    }
    let installed = install(dsn, &state, &digest, |_| Ok(()))?;
    release_slot(&owner, f)?;
    Ok(extend(
        extend(read_control(&owner)?, installed),
        json!({"reconciled_receipts":outstanding,"reconciliation_seconds":elapsed,"artifact":loaded}),
    ))
}
pub fn reconcile(dsn: &str, f: &Flower, path: &Path) -> Result<Value> {
    let owner = inbound::exclusive(dsn)?;
    let mut state = f.status()?;
    if state["authority"] != "postgres" {
        require_adoption(&state, &read_control(&owner)?["adoption"])?
    }
    let proof = if matches!(state["authority"].as_str(), Some("fenced" | "retired")) {
        read_control(&owner)?["proof"].take()
    } else {
        let p = reference(dsn, f, &owner)?;
        state = f.status()?;
        p
    };
    let digest = export(f, path, &state)?;
    let loaded = logical::load(dsn, path)?;
    let actual = compare_plans(dsn, &state, &proof, &digest)?;
    let diff = Pg::session(dsn)?.transaction(|db| {
        verify_stage(db, &state, &digest)?;
        db.one(
            "SELECT count(*) FILTER (WHERE s.command_id IS NOT NULL AND
                (s.id,s.version) IS DISTINCT FROM (b.id,b.version)),
                count(*) FILTER (WHERE s.command_id IS NULL)
             FROM delivery_stage.receipts s FULL JOIN delivery_bridge.receipts b USING(command_id)",
            &[],
        )
    })?;
    Ok(extend(
        loaded,
        json!({"verified_plans":actual,"recipient_missing_or_different":diff[0],"recipient_outside_snapshot":diff[1]}),
    ))
}

#[cfg(test)]
mod install_tests;
