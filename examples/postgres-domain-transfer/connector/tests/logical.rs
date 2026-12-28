//! Exercise the portable reader against a fresh PostgreSQL 17 cluster with
//! Flower offline. Child test processes isolate crash and environment changes.
mod db;
use anyhow::{Context, Result, ensure};
use delivery_connector::{
    logical::{load, snapshot, transaction},
    pg::Pg,
};
use serde_json::{Value, json};
use std::{
    env, fs,
    os::unix::fs::MetadataExt,
    path::Path,
    process::{Child, Command},
    thread,
    time::{Duration, Instant},
};
use tempfile::tempdir;

fn state(serial: u64) -> Value {
    json!({"source":"pg/1","generation":"A","snapshot":"0/1","position":"0/2","serial":serial})
}
fn plan(id: &str) -> Value {
    json!({"id":id,"route":null,"stops":"9007199254740993","command_id":null,"version":0})
}
fn delivered(id: &str) -> Value {
    json!({"id":id,"route":"West","stops":"10","command_id":format!("arrived-{id}"),"version":1})
}
fn receipt(row: &Value) -> Value {
    json!({"id":row["id"],"command_id":row["command_id"],"version":row["version"]})
}
fn write(path: &Path, state: &Value, rows: &[Value], receipts: &[Value]) -> Result<()> {
    snapshot(path, state, |writer| {
        for row in rows {
            writer.row(row)?
        }
        for entry in receipts {
            writer.receipt(entry)?
        }
        Ok(())
    })?;
    Ok(())
}
fn truncate_commit(path: &Path) -> Result<String> {
    let content = fs::read_to_string(path)?;
    fs::write(
        path,
        &content[..content.rfind(r#"{"commit""#).context("no commit")?],
    )?;
    Ok(content)
}
fn refused(result: Result<Value>, message: &str) {
    let error = result.unwrap_err();
    assert!(error.to_string().contains(message), "{error:#}");
}
struct WriterProcess(Child);
impl Drop for WriterProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn crashed_export_reuses_staging_and_keeps_published_file() -> Result<()> {
    let state = state(0);
    if let Some(path) = env::var_os("FLOWER_TEST_PENDING_EXPORT") {
        let path = Path::new(&path);
        snapshot(path, &state, |writer| {
            let mut row = plan("partial");
            row["route"] = json!("x".repeat(16_384));
            writer.row(&row)?;
            fs::write(path.with_extension("ready"), "ready")?;
            loop {
                thread::park()
            }
        })?;
        unreachable!()
    }
    let dir = tempdir()?;
    let path = dir.path().join("delivery.jsonl");
    let ready = path.with_extension("ready");
    let pending = dir.path().join(".flower-partial-exports");
    write(&path, &state, &[], &[])?;
    let original = fs::read(&path)?;
    let mut inodes = vec![];
    for _ in 0..2 {
        let mut writer = WriterProcess(
            Command::new(env::current_exe()?)
                .args([
                    "--exact",
                    "crashed_export_reuses_staging_and_keeps_published_file",
                ])
                .env("FLOWER_TEST_PENDING_EXPORT", &path)
                .spawn()?,
        );
        let deadline = Instant::now() + Duration::from_secs(15);
        while !ready.exists() {
            ensure!(
                Instant::now() < deadline && writer.0.try_wait()?.is_none(),
                "writer failed to start"
            );
            thread::sleep(Duration::from_millis(10));
        }
        fs::remove_file(&ready)?;
        for alias in [&path, &dir.path().join("DELIVERY.JSONL")] {
            if alias.exists() {
                let e = write(alias, &state, &[], &[]).unwrap_err();
                assert!(e.to_string().contains("another export owns"), "{e:#}");
            }
        }
        assert_eq!(fs::read_dir(&pending)?.count(), 1);
        inodes.push(pending.join("delivery.jsonl").metadata()?.ino());
        assert_eq!(fs::read(&path)?, original);
    }
    assert_eq!(inodes[0], inodes[1]);
    write(&path, &state, &[], &[])?;
    assert_eq!(fs::read(&path)?, original);
    assert_eq!(fs::read_dir(&pending)?.count(), 0);
    assert_eq!(fs::read_dir(dir.path())?.count(), 2);
    Ok(())
}

#[test]
fn transaction_writer_rejects_lossy_or_impossible_archives() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("transaction.jsonl");
    let mut state = state(0);
    state["snapshot"] = json!("0/10");
    state["position"] = json!("0/20");
    transaction(&path, &state, &json!("0/10"), &[])?;
    let original = fs::read(&path)?;
    for change in [
        json!({"op":"patch","id":"A","stops":9007199254740993i64}),
        json!({"op":"put","id":"A","route":null}),
        json!({"op":"move","id":"A","old_id":"A"}),
        json!({"op":"delete","id":"A","route":null}),
        json!({"op":"patch","id":"A","route":"x".repeat(16_385)}),
    ] {
        assert!(transaction(&path, &state, &json!("0/10"), &[change]).is_err());
        assert_eq!(fs::read(&path)?, original);
    }
    assert!(
        transaction(&path, &state, &json!("0/F"), &[])
            .unwrap_err()
            .to_string()
            .contains("invalid transaction range")
    );
    assert_eq!(fs::read(&path)?, original);
    Ok(())
}

#[test]
fn retry_after_storage_limit() -> Result<()> {
    if let Some(path) = env::var_os("FLOWER_TEST_BUDGET_PATH") {
        let path = Path::new(&path);
        let mut row = plan("parcel📦");
        row["route"] = json!("Café");
        let dsn = env::var("FLOWER_TEST_DSN")?;
        match env::var("FLOWER_TEST_OPERATION")?.as_str() {
            "reject-write" => {
                let err = write(path, &state(0), &[row], &[]).unwrap_err();
                assert!(err.to_string().contains("DELIVERY_MAX_FILE_BYTES"));
                assert!(!path.exists());
            }
            "write" => write(path, &state(0), &[row], &[])?,
            "reject-read" => refused(load(&dsn, path), "DELIVERY_MAX_FILE_BYTES"),
            "read" => {
                assert_eq!(load(&dsn, path)?["records"], 1);
                let db = Pg::connect(&dsn)?;
                assert_eq!(
                    db.one("SELECT id, route FROM delivery_stage.plans", &[])?,
                    json!(["parcel📦", "Café"])
                );
            }
            _ => unreachable!(),
        }
        return Ok(());
    }
    let (dir, pg) = db::start()?;
    for (operation, budget) in [
        ("reject-write", "80"),
        ("write", "2048"),
        ("reject-read", "80"),
        ("read", "2048"),
    ] {
        let status = Command::new(env::current_exe()?)
            .args(["--exact", "retry_after_storage_limit"])
            .env("FLOWER_TEST_BUDGET_PATH", dir.path().join("frozen.jsonl"))
            .env("FLOWER_TEST_DSN", &pg.dsn)
            .env("FLOWER_TEST_OPERATION", operation)
            .env("DELIVERY_MAX_FILE_BYTES", budget)
            .env("PGCLIENTENCODING", "LATIN1")
            .status()?;
        ensure!(status.success(), "{operation} failed");
    }
    Ok(())
}

#[test]
fn drifted_stage_rejects_lossy_types_and_discarded_receipts() -> Result<()> {
    let (dir, pg) = db::start()?;
    let db = Pg::connect(&pg.dsn)?;
    let path = dir.path().join("snapshot.jsonl");
    write(&path, &state(0), &[], &[])?;
    load(&pg.dsn, &path)?;
    let receipt = json!({"id":"deleted","command_id":"arrived","version":1});
    write(&path, &state(1), &[plan("A")], &[receipt])?;
    db.exec("ALTER TABLE delivery_stage.plans ALTER COLUMN stops TYPE double precision")?;
    refused(load(&pg.dsn, &path), "incompatible private delivery_stage");
    db.exec(
        "ALTER TABLE delivery_stage.plans ALTER COLUMN stops TYPE bigint;
        CREATE FUNCTION delivery_stage.skip_row() RETURNS trigger LANGUAGE plpgsql
        AS $$ BEGIN RETURN NULL; END $$;
        CREATE TRIGGER skip_row BEFORE INSERT ON delivery_stage.receipts FOR EACH ROW
        EXECUTE FUNCTION delivery_stage.skip_row()",
    )?;
    refused(load(&pg.dsn, &path), "incompatible private delivery_stage");
    db.exec("DROP TRIGGER skip_row ON delivery_stage.receipts")?;
    assert_eq!(load(&pg.dsn, &path)?["records"], 2);
    assert_eq!(
        db.one(
            "SELECT p.stops,r.id,r.command_id,r.version FROM delivery_stage.plans p
        CROSS JOIN delivery_stage.receipts r",
            &[]
        )?,
        json!([9007199254740993i64, "deleted", "arrived", 1])
    );
    db.exec("TRUNCATE delivery_stage.control")?;
    refused(load(&pg.dsn, &path), "expected one row");
    Ok(())
}

#[test]
fn exact_snapshot_retry_preserves_ready_rows_and_verifies_bytes() -> Result<()> {
    let (dir, pg) = db::start()?;
    let db = Pg::connect(&pg.dsn)?;
    let path = dir.path().join("snapshot.jsonl");
    let row = delivered("a");
    let receipt = receipt(&row);
    let state = state(1);
    write(
        &path,
        &state,
        std::slice::from_ref(&row),
        std::slice::from_ref(&receipt),
    )?;
    let loaded = load(&pg.dsn, &path)?;
    let tuples = || {
        db.one(
            "SELECT c.xmin::text,p.xmin::text,r.xmin::text FROM delivery_stage.control c,
        delivery_stage.plans p,delivery_stage.receipts r WHERE c.ready",
            &[],
        )
    };
    let before = tuples()?;
    assert_eq!(load(&pg.dsn, &path)?, loaded);
    assert_eq!(tuples()?, before);
    fs::write(&path, fs::read_to_string(&path)?.replace("West", "East"))?;
    refused(load(&pg.dsn, &path), "digest");
    assert_eq!(tuples()?, before);
    snapshot(&path, &state, |writer| {
        writer.receipt(&receipt)?;
        writer.row(&row)
    })?;
    let reordered = load(&pg.dsn, &path)?;
    assert_ne!(reordered["sha256"], loaded["sha256"]);
    assert_eq!(reordered["boundary"], loaded["boundary"]);
    Ok(())
}

#[test]
fn same_boundary_requires_the_same_plans_and_entire_ledger() -> Result<()> {
    let (dir, pg) = db::start()?;
    let db = Pg::connect(&pg.dsn)?;
    let path = dir.path().join("snapshot.jsonl");
    let state = state(1);
    // Cross the reader's 64-row staging boundary before the disagreement.
    let rows = (0..65).map(|id| plan(&id.to_string())).collect::<Vec<_>>();
    let receipt = json!({"id":"removed","command_id":"arrived","version":1});
    write(&path, &state, &rows, std::slice::from_ref(&receipt))?;
    let original = load(&pg.dsn, &path)?;
    for change in ["edited", "missing", "wrong receipt", "duplicate"] {
        let mut plans = rows.clone();
        let mut last = receipt.clone();
        match change {
            "edited" => plans.last_mut().unwrap()["route"] = json!(""),
            "missing" => {
                plans.pop();
            }
            "wrong receipt" => last["id"] = json!("different"),
            "duplicate" => *plans.last_mut().unwrap() = rows[0].clone(),
            _ => unreachable!(),
        }
        write(&path, &state, &plans, &[last])?;
        refused(load(&pg.dsn, &path), "same boundary");
        assert_eq!(
            db.one("SELECT digest FROM delivery_stage.control WHERE ready", &[])?[0],
            original["sha256"]
        );
        assert_eq!(
            db.one(
                "SELECT count(*) FROM delivery_stage.plans WHERE route IS NULL",
                &[]
            )?[0],
            rows.len()
        );
        assert_eq!(
            db.one("SELECT command_id,id FROM delivery_stage.receipts", &[])?,
            json!(["arrived", "removed"])
        );
    }
    let mut reversed = rows;
    reversed.reverse();
    write(&path, &state, &reversed, &[receipt])?;
    // A real FIFO forces the streaming reader to compare without seeking.
    let fifo = dir.path().join("stream");
    ensure!(
        Command::new("mkfifo").arg(&fifo).status()?.success(),
        "mkfifo failed"
    );
    let bytes = fs::read(path)?;
    let reordered = thread::scope(|scope| {
        let writer = scope.spawn(|| fs::write(&fifo, bytes));
        let result = load(&pg.dsn, &fifo);
        writer.join().unwrap()?;
        result
    })?;
    assert_ne!(reordered["sha256"], original["sha256"]);
    assert_eq!(reordered["boundary"], original["boundary"]);
    Ok(())
}

#[test]
fn reader_keeps_published_generation_across_replacement() -> Result<()> {
    let (dir, pg) = db::start()?;
    let path = dir.path().join("domain.jsonl");
    let mut state = state(1);
    let first = delivered("a");
    write(
        &path,
        &state,
        std::slice::from_ref(&first),
        &[receipt(&first)],
    )?;
    load(&pg.dsn, &path)?;
    let control = "SELECT ready,boundary->>'generation' FROM delivery_stage.control";
    for identical in [true, false] {
        let old = Pg::connect(&pg.dsn)?;
        old.exec("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")?;
        assert_eq!(old.one(control, &[])?, json!([true, "A"]));
        if !identical {
            let mut next = delivered("b");
            next["route"] = Value::Null;
            state["generation"] = json!("B");
            write(
                &path,
                &state,
                std::slice::from_ref(&next),
                &[receipt(&next)],
            )?;
            let complete = truncate_commit(&path)?;
            refused(load(&pg.dsn, &path), "missing commit");
            assert_eq!(
                Pg::connect(&pg.dsn)?
                    .one("SELECT ready,boundary FROM delivery_stage.control", &[])?,
                json!([false, null])
            );
            fs::write(&path, complete)?;
        }
        load(&pg.dsn, &path)?;
        assert_eq!(
            old.one("SELECT * FROM delivery_stage.plans", &[])?,
            json!(["a", "West", 10, "arrived-a", 1])
        );
        assert_eq!(
            old.one("SELECT * FROM delivery_stage.receipts", &[])?,
            json!(["arrived-a", "a", 1])
        );
    }
    let fresh = Pg::connect(&pg.dsn)?;
    assert_eq!(fresh.one(control, &[])?, json!([true, "B"]));
    assert_eq!(
        fresh.one("SELECT id,command_id FROM delivery_stage.plans", &[])?,
        json!(["b", "arrived-b"])
    );
    Ok(())
}

#[test]
fn snapshot_incremental_and_failed_import() -> Result<()> {
    let (dir, pg) = db::start()?;
    let db = Pg::connect(&pg.dsn)?;
    let path = dir.path().join("domain.jsonl");
    let mut state = state(1);
    state["position"] = json!("0/F");
    let a =
        json!({"id":"a","route":"Depot","stops":"9007199254740993","command_id":"ok","version":1});
    let b = json!({"id":"b","route":"Old","stops":"-9223372036854775808","command_id":null,"version":0});
    let ledger = [receipt(&a)];
    write(&path, &state, &[a, b.clone()], &ledger)?;
    load(&pg.dsn, &path)?;
    let changes = [
        json!({"op":"move","old_id":"a","id":"c"}),
        json!({"op":"patch","id":"c","route":null}),
        json!({"op":"delete","id":"b"}),
        json!({"op":"put","id":"a","route":"New","stops":"9223372036854775807"}),
    ];
    state["position"] = json!("0/10");
    transaction(&path, &state, &json!("0/F"), &changes)?;
    let result = load(&pg.dsn, &path)?;
    assert_eq!(load(&pg.dsn, &path)?, result);
    assert_eq!(
        db.query("SELECT * FROM delivery_stage.plans ORDER BY id", &[])?,
        [
            json!(["a", "New", i64::MAX, "ok", 1]),
            json!(["c", null, 9007199254740993i64, null, 0])
        ]
    );
    transaction(&path, &state, &json!("0/F"), &[])?;
    refused(load(&pg.dsn, &path), "conflicting replay");
    state["position"] = json!("0/30");
    for (previous, source) in [("0/20", "pg/1"), ("0/10", "other")] {
        let mut modified = state.clone();
        modified["source"] = json!(source);
        transaction(&path, &modified, &json!(previous), &[])?;
        refused(load(&pg.dsn, &path), "gap or different");
    }

    // The failed delete must roll back the preceding patch, including quoted text.
    let invalid = [
        json!({"op":"patch","id":"c","route":"driver's stop; SELECT 1"}),
        json!({"op":"delete","id":"missing"}),
    ];
    transaction(&path, &state, &json!("0/10"), &invalid)?;
    refused(load(&pg.dsn, &path), "missing plan");
    assert_eq!(
        db.one("SELECT route FROM delivery_stage.plans WHERE id='c'", &[])?,
        json!([null])
    );
    transaction(
        &path,
        &state,
        &json!("0/10"),
        &[json!({"op":"delete","id":"a"})],
    )?;
    truncate_commit(&path)?;
    refused(load(&pg.dsn, &path), "missing commit");
    assert_eq!(
        db.one(
            "SELECT boundary->>'position' FROM delivery_stage.control WHERE ready",
            &[]
        )?,
        json!(["0/10"])
    );
    assert_eq!(
        db.one("SELECT stops FROM delivery_stage.plans WHERE id='a'", &[])?,
        json!([i64::MAX])
    );

    // A bad checksum after a committed staging batch must keep the stage unreadable.
    let many = (0..70)
        .map(|id| {
            let mut row = b.clone();
            row["id"] = json!(id.to_string());
            row
        })
        .collect::<Vec<_>>();
    state["serial"] = json!(0);
    write(&path, &state, &many, &[])?;
    let original = fs::read_to_string(&path)?;
    fs::write(&path, original.replacen("Old", "Bad", 1))?;
    refused(load(&pg.dsn, &path), "digest");
    assert_eq!(
        db.one("SELECT ready FROM delivery_stage.control", &[])?,
        json!([false])
    );
    fs::write(&path, original)?;
    assert_eq!(load(&pg.dsn, &path)?["records"], many.len());
    Ok(())
}

/// Captured with logical.write_snapshot and write_transaction at a7b1686.
/// Preserve the bytes of a published file across the operator upgrade.
#[test]
fn previous_writer_files_remain_readable_and_byte_exact() -> Result<()> {
    let (dir, pg) = db::start()?;
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let state = json!({"source":"original","generation":"1-initial","snapshot":"1/A","position":"1/B","serial":1});
    let row = json!({"id":"start-📦","route":"café","stops":"9007199254740993","version":1,"command_id":"cmd"});
    let out = dir.path().join("export.jsonl");
    write(&out, &state, std::slice::from_ref(&row), &[receipt(&row)])?;
    assert_eq!(fs::read(&out)?, include_bytes!("fixtures/snapshot.jsonl"));
    assert_eq!(load(&pg.dsn, &fixture.join("snapshot.jsonl"))?["serial"], 1);
    let mut next = state;
    next["position"] = json!("1/C");
    transaction(
        &out,
        &next,
        &json!("1/B"),
        &[json!({"op":"move","old_id":"start-📦","id":"end","stops":"-9223372036854775808"})],
    )?;
    assert_eq!(fs::read(&out)?, include_bytes!("fixtures/increment.jsonl"));
    let loaded = load(&pg.dsn, &fixture.join("increment.jsonl"))?;
    assert_eq!(loaded["boundary"]["position"], "1/C");
    let reader = Pg::session(&pg.dsn)?;
    assert_eq!(
        reader.one("SELECT * FROM delivery_stage.plans", &[])?,
        json!(["end", "café", i64::MIN, null, 0])
    );
    assert_eq!(
        reader.one("SELECT * FROM delivery_stage.receipts", &[])?,
        json!(["cmd", "start-📦", 1])
    );
    Ok(())
}
