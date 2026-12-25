//! Fault injection in a second connector process. No caller-supplied database
//! is used by the controller. The child blocks until explicitly continued.
use super::*;
use crate::logical::lsn;
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Stdio};

pub fn barrier(mode: &str, event: &str) -> Result<Value> {
    let dsn = env::var("PG_DSN")?;
    let f = Flower::from_env("operator", false)?;
    let mut stopped = false;
    let mut hook = |name: &str, info: Value| -> Result<()> {
        if !stopped
            && name == event
            && (!matches!(name, "before_apply" | "after_apply") || number(&info["changes"])? != 0)
        {
            stopped = true;
            println!("{}", extend(info, json!({"barrier":name})));
            io::stdout().flush()?;
            let mut line = String::new();
            io::stdin().read_line(&mut line)?;
            ensure!(
                line.trim() == "continue",
                "rehearsal controller disconnected"
            );
        }
        Ok(())
    };
    let mut result = match mode {
        "bootstrap" | "rebuild" => inbound::bootstrap(&dsn, &f, mode == "rebuild", &mut hook)?,
        "resume" => inbound::resume(&dsn, &f, &mut hook)?,
        _ => bail!("unknown barrier command"),
    };
    result["connector_peak_rss_bytes"] = json!(peak_memory()?);
    Ok(result)
}

struct Paused {
    child: Child,
    before: Value,
    finished: mpsc::Receiver<Result<Value>>,
}

impl Drop for Paused {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Paused {
    fn at(node: &PrivateNode, dsn: &str, mode: &str, event: &str) -> Result<Self> {
        let mut child = node
            .command(&env::current_exe()?)
            .args(["barrier", mode, event])
            .env("PG_DSN", dsn)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let mut output = BufReader::new(child.stdout.take().context("missing barrier pipe")?);
        let (ready, rx) = mpsc::channel();
        let (done, finished) = mpsc::channel();
        let mut job = Self {
            child,
            before: Value::Null,
            finished,
        };
        thread::spawn(move || {
            let mut line = String::new();
            let first = (|| -> Result<Value> {
                ensure!(
                    output.read_line(&mut line)? > 0,
                    "worker exited before reaching barrier"
                );
                Ok(serde_json::from_str(&line)?)
            })();
            if ready.send(first).is_ok() {
                let _ = done.send(serde_json::from_reader(output).map_err(Into::into));
            }
        });
        job.before = rx
            .recv_timeout(Duration::from_secs(90))
            .with_context(|| format!("{mode} did not reach {event}"))??;
        ensure!(
            job.before["barrier"] == event,
            "wrong barrier: {}",
            job.before
        );
        Ok(job)
    }

    fn resume(mut self) -> Result<Value> {
        self.child
            .stdin
            .take()
            .context("worker stdin")?
            .write_all(b"continue\n")?;
        let result = self.finished.recv_timeout(Duration::from_secs(90))??;
        ensure!(
            self.child.wait()?.success(),
            "child failed after continuation"
        );
        Ok(result)
    }

    fn crash(mut self) -> Result<()> {
        self.child.kill()?;
        ensure!(
            !self.child.wait()?.success(),
            "child exited before interruption"
        );
        Ok(())
    }
}

fn denied(f: &Flower) -> Result<Value> {
    let s = f.status()?;
    let error = f
        .query(
            "rows",
            json!({"generation":s["generation"],"position":s["position"],
        "serial":s["serial"],"limit":1,"after":null}),
        )
        .err()
        .context("incomplete generation was readable")?;
    ensure!(
        error
            .downcast_ref::<FlowerError>()
            .is_some_and(|e| e.code == "WRONG_PHASE"),
        "{error}"
    );
    Ok(s["phase"].clone())
}

// Export a reference snapshot at the exact marker. The lock is short-lived.
// Writers continue during the independent scan and the Flower comparison.
fn compare(pg: &Connections, f: &Flower) -> Result<Value> {
    let owner = inbound::exclusive(&pg.operator)?;
    let snapshot = Pg::connect(&pg.admin)?;
    let marker = Pg::connect(&pg.admin)?.transaction(|locker| {
        locker.exec("LOCK TABLE public.route_plan IN SHARE MODE")?;
        let id = locker.one("SELECT pg_export_snapshot()", &[])?;
        let id = text(&id[0])?;
        ensure!(
            id.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-'),
            "bad snapshot id"
        );
        snapshot.exec("BEGIN ISOLATION LEVEL REPEATABLE READ")?;
        snapshot.exec(&format!("SET TRANSACTION SNAPSHOT '{id}'"))?;
        snapshot.exec("LOCK TABLE ONLY public.route_plan IN ACCESS SHARE MODE NOWAIT")?;
        inbound::emit_marker(locker)
    })?;
    snapshot.exec(
        "CREATE TEMP TABLE expected ON COMMIT PRESERVE ROWS AS TABLE public.route_plan; COMMIT",
    )?;
    let start = Instant::now();
    let result = inbound::resume_to_marker(&pg.operator, f, &owner, Some(marker.clone()))?;
    let status = f.status()?;
    ensure!(
        result["position"] == status["position"],
        "replica advanced past reference marker"
    );
    snapshot.exec("CREATE TEMP TABLE observed (LIKE public.route_plan INCLUDING ALL)")?;
    let mut cursor = Value::Null;
    loop {
        let page = f.query(
            "rows",
            json!({"generation":status["generation"],"position":status["position"],
            "serial":status["serial"],"after":cursor,"limit":32}),
        )?;
        snapshot.execute(
            "INSERT INTO observed SELECT id,route,stops
            FROM jsonb_to_recordset($1::jsonb) AS t(id text, route text, stops bigint)",
            &[&page["items"].to_string()],
        )?;
        cursor = page["next"].clone();
        if cursor.is_null() {
            break;
        }
    }
    let diff = snapshot.query(
        "SELECT * FROM ((TABLE expected EXCEPT ALL TABLE observed)
                  UNION ALL (TABLE observed EXCEPT ALL TABLE expected)) diff LIMIT 1",
        &[],
    )?;
    ensure!(
        diff.is_empty(),
        "key/value/deletion differs at marker {marker}: {diff:?}"
    );
    let evidence = snapshot.transaction(|db| {
        db.exec(
            r#"DECLARE domain_evidence CURSOR FOR
               SELECT id, route, stops::text FROM expected ORDER BY id COLLATE "C""#,
        )?;
        let mut hash = Sha256::new();
        let mut n = 0;
        loop {
            let rows = db.query("FETCH 64 FROM domain_evidence", &[])?;
            if rows.is_empty() {
                break;
            }
            n += rows.len();
            for row in rows {
                hash.update(logical::record(&row)?);
            }
        }
        Ok(json!({"rows":n, "sha256":format!("{:x}", hash.finalize())}))
    })?;
    Ok(extend(
        evidence,
        json!({"position":status["position"],"marker":marker,
        "symmetric_difference":0,"compare_seconds":start.elapsed().as_secs_f64()}),
    ))
}

fn archive_replay(pg: &Connections, node: &PrivateNode, f: &Flower, db: &Pg) -> Result<Value> {
    let dest = tempfile::tempdir()?;
    let path = dest.path().join("snapshot.jsonl");
    outbound::export(f, &path, &f.status()?)?;
    logical::load(&pg.operator, &path)?;
    db.exec(
        "BEGIN;
        UPDATE public.route_plan SET id='archived-key' WHERE id='moved-route';
        DELETE FROM public.route_plan WHERE id='pending-copy';
        INSERT INTO public.route_plan VALUES ('pending-copy','archive replay',-1);
        COMMIT",
    )?;
    let archive = dest.path().join("increments");
    fs::create_dir(&archive)?;
    let cmd = node
        .command(&env::current_exe()?)
        .args(["inbound", "resume"])
        .env("PG_DSN", &pg.operator)
        .env("DELIVERY_ARCHIVE_DIR", &archive)
        .stderr(Stdio::inherit())
        .output()?;
    ensure!(cmd.status.success(), "archived resume failed");
    let result: Value = serde_json::from_slice(&cmd.stdout)?;
    ensure!(result["changes"] == 3, "wrong transaction size: {result}");
    let mut files = vec![];
    for entry in fs::read_dir(archive)? {
        let path = entry?.path();
        if path.extension().is_some_and(|s| s == "jsonl") {
            let mut line = String::new();
            BufReader::new(File::open(&path)?).read_line(&mut line)?;
            let header: Value = serde_json::from_str(&line)?;
            files.push((lsn(&header["boundary"]["position"])?, path));
        }
    }
    ensure!(!files.is_empty(), "no archived transactions");
    files.sort();
    for (_, file) in &files {
        let first = logical::load(&pg.operator, file)?;
        ensure!(
            logical::load(&pg.operator, file)? == first,
            "archive retry changed outcome"
        );
    }
    let check = db.one(
        "SELECT (SELECT boundary->>'position' FROM delivery_stage.control WHERE ready),
        NOT EXISTS ((SELECT id, route, stops FROM delivery_stage.plans EXCEPT ALL TABLE public.route_plan)
        UNION ALL (TABLE public.route_plan EXCEPT ALL SELECT id, route, stops FROM delivery_stage.plans))",
        &[],
    )?;
    ensure!(
        check == json!([result["position"], true]),
        "archive mismatch: {check}"
    );
    Ok(
        json!({"position":result["position"],"archive_files":files.len(),"changes":result["changes"],"symmetric_difference":0}),
    )
}

fn lose_wal(db: &Pg, slot: &str) -> Result<Value> {
    let sizes = db.one(
        "SELECT pg_size_bytes(current_setting('max_slot_wal_keep_size')),
                pg_size_bytes(current_setting('wal_segment_size'))",
        &[],
    )?;
    let cap = number(&sizes[0])?;
    ensure!(
        cap <= 128 * 1024 * 1024,
        "private WAL cap must be at most 128 MiB"
    );
    let segment = number(&sizes[1])?;
    for _ in 0..(cap / segment + 8) {
        inbound::emit_marker(db)?;
        db.exec("SELECT pg_switch_wal()")?;
    }
    db.exec("CHECKPOINT")?;
    let row = db.one(
        "SELECT invalidation_reason FROM pg_replication_slots WHERE slot_name=$1",
        &[slot],
    )?;
    ensure!(row[0] == "wal_removed", "slot was not invalidated: {row}");
    Ok(row[0].clone())
}

fn invalidated(pg: &Connections, f: &Flower, reason: &str) -> Result<Value> {
    let state = inbound::status(&pg.operator, f)?;
    ensure!(
        state["transfer_state"] == reason && state["current"] == false,
        "unexpected status: {state}"
    );
    let refusal = resume(pg, f)
        .err()
        .with_context(|| format!("resume accepted {reason}"))?;
    ensure!(
        refusal
            .downcast_ref::<inbound::Refusal>()
            .is_some_and(|e| e.name() == reason),
        "unexpected resume refusal: {refusal}"
    );
    ensure!(
        denied(f)? == "invalid",
        "invalidated generation remained available"
    );
    Ok(state)
}

pub(super) fn exercise(
    pg: &Connections,
    node: &PrivateNode,
    f: &Flower,
    rows: usize,
) -> Result<Value> {
    let db = Pg::session(&pg.admin)?;
    db.execute(
        "INSERT INTO public.route_plan
        SELECT 'rehearsal-' || lpad(i::text,8,'0'), 'route-' || (i % 19), i::bigint
        FROM generate_series(1,$1::integer) i",
        &[&rows.to_string()],
    )?;
    db.exec(
        "ALTER TABLE public.route_plan ALTER COLUMN route SET STORAGE EXTERNAL;
        UPDATE public.route_plan SET route=(SELECT string_agg(md5(g::text),'')
            FROM generate_series(1,256) g) WHERE id='rehearsal-00000007'",
    )?;
    let job = Paused::at(node, &pg.operator, "bootstrap", "copy_batch")?;
    ensure!(
        job.before["last_id"] == "rehearsal-00000032",
        "wrong copy batch"
    );
    db.exec(
        "BEGIN; DELETE FROM public.route_plan WHERE id='rehearsal-00000001';
        INSERT INTO public.route_plan VALUES ('pending-copy','added',11); COMMIT",
    )?;
    let busy = inbound::status(&pg.operator, f)?;
    ensure!(
        busy["transfer_state"] == "busy" && busy["phase"] == "copy" && busy["current"] == false,
        "{busy}"
    );
    let copy = |stops: &str| {
        f.mutate(
            "copy",
            json!({"generation":busy["generation"],
        "rows":[{"id":job.before["last_id"],"route":"route-13","stops":stops}]}),
        )
    };
    copy("32")?;
    rejected(copy("33"), "SNAPSHOT_CONFLICT")?;
    let observation = &busy["source_observation"];
    ensure!(
        observation["confirmed"] == busy["snapshot"]
            && number(&observation["retained_wal_bytes"])? > 0,
        "{observation}"
    );
    let unconfirmed = number(&observation["unconfirmed_wal_bytes"])?;
    ensure!(
        unconfirmed > 0
            && lsn(&observation["source_head"])? == lsn(&observation["confirmed"])? + unconfirmed,
        "{observation}"
    );
    job.crash()?;
    let interrupted = denied(f)?;
    let first = f.status()?["generation"].clone();
    ensure!(
        inbound::status(&pg.operator, f)?["recovery"] == "run rebuild",
        "missing copy recovery instruction"
    );

    let live = Paused::at(node, &pg.operator, "rebuild", "copy_batch")?;
    ensure!(
        live.before["last_id"] == "rehearsal-00000032",
        "wrong copy boundary"
    );
    db.exec("BEGIN;
        DELETE FROM public.route_plan WHERE id='rehearsal-00000002';
        UPDATE public.route_plan SET route=NULL, stops=-9223372036854775808 WHERE id='rehearsal-00000003';
        UPDATE public.route_plan SET id='moved-route', stops=9007199254740993 WHERE id='rehearsal-00000007';
        UPDATE public.route_plan SET route='later route' WHERE id='rehearsal-00000080';
        INSERT INTO public.route_plan VALUES ('arrival',NULL,9223372036854775807); COMMIT")?;
    let copied = live.resume()?;
    ensure!(
        copied["generation"] != first && copied["changes"] == 5,
        "wrong copy result: {copied}"
    );
    let copy_check = compare(pg, f)?;
    ensure!(copy_check["rows"] == rows, "wrong row count");
    let archived = archive_replay(pg, node, f, &db)?;

    let mut crashes = json!({});
    for stage in ["before_apply", "after_apply"] {
        db.exec("UPDATE public.route_plan SET stops=stops+1 WHERE id IN ('rehearsal-00000011','rehearsal-00000012')")?;
        let old = f.status()?["position"].clone();
        let job = Paused::at(node, &pg.operator, "resume", stage)?;
        let info = job.before.clone();
        ensure!(info["changes"] == 2, "source transaction was split");
        job.crash()?;
        let target = f.status()?["position"].clone();
        let slot = inbound::status(&pg.operator, f)?;
        let expected = if stage == "before_apply" {
            &old
        } else {
            &info["position"]
        };
        ensure!(&target == expected, "wrong crash position: {target}");
        ensure!(
            lsn(&slot["confirmed"])? < lsn(&info["position"])?,
            "source advanced before feedback"
        );
        let replay = resume(pg, f)?;
        ensure!(
            stage == "before_apply" || number(&replay["replayed_transactions"])? > 0,
            "committed transaction was not replayed"
        );
        crashes[stage] = json!({"before":old,"commit":info["position"],"target_after_kill":target,
            "source_confirmation":slot["confirmed"],"replay":replay,"verified":compare(pg,f)?});
    }
    let start = Instant::now();
    for i in 0..16 {
        db.execute(
            "UPDATE public.route_plan SET route=$1 WHERE id IN
            (SELECT id FROM public.route_plan ORDER BY id LIMIT 8)",
            &[&format!("run-{i}")],
        )?;
    }
    let outage = start.elapsed().as_secs_f64();
    let backlog = resume(pg, f)?;
    ensure!(
        backlog["changes"] == 128,
        "backlog was not drained: {backlog}"
    );
    let current = inbound::status(&pg.operator, f)?;
    let lost = lose_wal(&db, text(&current["slot"])?)?;
    let report = invalidated(pg, f, "HistoryLost")?;
    let recovered = bootstrap(pg, f, true)?;
    ensure!(
        recovered["generation"] != current["generation"],
        "generation reused after WAL loss"
    );
    let history = compare(pg, f)?;
    db.exec("ALTER TABLE public.route_plan ADD COLUMN dispatcher text")?;
    let mismatch = invalidated(pg, f, "SchemaMismatch")?;
    db.exec("ALTER TABLE public.route_plan DROP COLUMN dispatcher")?;
    let repaired = bootstrap(pg, f, true)?;
    ensure!(
        repaired["generation"] != recovered["generation"],
        "generation reused after DDL"
    );
    // Removing and restoring the publication changes the epoch even when
    // the final catalog has its original shape.
    db.exec("ALTER PUBLICATION flower_delivery_plan DROP TABLE public.route_plan")?;
    db.exec("UPDATE public.route_plan SET route='publication was offline' WHERE id='arrival'")?;
    db.exec("ALTER PUBLICATION flower_delivery_plan ADD TABLE public.route_plan")?;
    let reverted = invalidated(pg, f, "SchemaMismatch")?;
    let last = bootstrap(pg, f, true)?;
    ensure!(
        last["generation"] != repaired["generation"],
        "generation reused after publication change"
    );
    outbound::setup(&pg.admin)?;
    ensure!(
        inbound::status(&pg.operator, f)?["current"] == true,
        "idempotent setup changed the epoch"
    );
    Ok(
        json!({"dataset_rows":rows,"interrupted_generation":first,"unreadable_phase":interrupted,
        "bootstrap":copied,"busy_copy_observation":observation,"bootstrap_verification":copy_check,
        "archive_replay":archived,"apply_crashes":crashes,"outage_load_seconds":outage,
        "backlog_drain":backlog,"lost_history":lost,"lost_status":report,
        "rebuilt_generation":recovered["generation"],"history_verification":history,
        "incompatible_status":mismatch,"reverted_publication_status":reverted,
        "final_snapshot":last["snapshot"],"final_verification":compare(pg,f)?}),
    )
}
