mod common;
mod db;
use anyhow::{Result, bail};
use delivery_connector::{inbound::*, outbound::*, pg::Pg};
use serde_json::json;

#[test]
fn rapid_operator_handoffs_still_refuse_an_active_owner() -> Result<()> {
    let (_logs, pg) = db::start()?;
    for _ in 0..16 {
        drop(exclusive(&pg.dsn)?);
    }
    let owner = exclusive(&pg.dsn)?;
    let blocked = exclusive(&pg.dsn)
        .err()
        .expect("concurrent operator admitted");
    assert!(blocked.to_string().contains("another transfer operator"));
    drop(owner);
    exclusive(&pg.dsn)?;
    Ok(())
}

#[test]
fn a_live_sender_keeps_its_slot_after_the_operator_lock_is_free() -> Result<()> {
    let (logs, pg, db) = common::installed()?;
    let node = common::node(logs.path())?;
    let f = node.client("operator", false)?;
    bootstrap(&pg.dsn, &f, false, &mut |_, _| Ok(()))?;
    let before = f.status()?;
    let slot = db.one("SELECT slot_name FROM pg_replication_slots", &[])?;
    let sender = Pg::replication(&pg.dsn)?;
    sender.exec(&format!(
        "START_REPLICATION SLOT {} LOGICAL 0/0 (proto_version '1', publication_names 'flower_delivery_plan')",
        delivery_connector::text(&slot[0])?
    ))?;
    let blocked = resume(&pg.dsn, &f, &mut |_, _| Ok(())).unwrap_err();
    assert!(blocked.to_string().contains("active reader"), "{blocked}");
    assert_eq!(f.status()?, before);
    assert_eq!(
        db.one("SELECT active FROM pg_replication_slots", &[])?[0],
        true
    );
    drop(sender);
    resume(&pg.dsn, &f, &mut |_, _| Ok(()))?;
    Ok(())
}

#[test]
fn round_trip() -> Result<()> {
    let (logs, pg) = db::start()?;
    let node = common::node(logs.path())?;
    let dsn = &pg.dsn;
    let f = node.client("operator", false)?;
    let app = node.client("delivery", false)?;
    let worker = node.client("operator", true)?;
    assert_eq!(status(dsn, &f)?["transfer_state"], "unconfigured");
    setup(dsn)?;
    assert_eq!(status(dsn, &f)?["transfer_state"], "empty");
    let db = Pg::session(dsn)?;
    db.exec("INSERT INTO route_plan VALUES ('X','Plan',1)")?;
    let prior = pg_deliver(dsn, "first", "X")?;
    let copied = bootstrap(dsn, &f, false, &mut |_, _| Ok(()))?;
    assert_eq!(copied["copy_rows"], 1);
    adopt(dsn, &f)?;
    assert_eq!(app.mark("X", "first")?, prior);
    for cmd in ["second", "third"] {
        app.mark("X", cmd)?;
    }
    assert_eq!(
        worker_once(&db, &worker, "worker", 30000, true)?["applied"],
        2
    );
    db.exec("UPDATE route_plan SET stops=9223372036854775807 WHERE id='X'")?;
    let preflight = reconcile(dsn, &f, &logs.path().join("pre.jsonl"))?;
    assert_eq!(preflight["recipient_missing_or_different"], 0);
    let path = logs.path().join("frozen.jsonl");
    let result = cutover(dsn, &f, &path, || Ok(()))?;
    assert_eq!(result["phase"], "postgres_exit");
    assert_eq!(result["slot_released"], true);
    assert_eq!(pg_deliver(dsn, "fourth", "X")?["version"], 4);
    Ok(())
}

#[test]
fn rejects_non_durable_primary() -> Result<()> {
    use std::time::{Duration, Instant};
    for setting in ["fsync", "full_page_writes"] {
        let (_logs, pg) = db::start()?;
        let db = Pg::connect(&pg.dsn)?;
        db.exec(&format!("ALTER SYSTEM SET {setting}=off"))?;
        db.exec("SELECT pg_reload_conf()")?;
        let start = Instant::now();
        while db.one("SELECT current_setting($1)", &[setting])?[0] != "off" {
            if start.elapsed() > Duration::from_secs(5) {
                bail!("postmaster did not reload {setting}")
            }
            std::thread::sleep(Duration::from_millis(10))
        }
        assert!(Pg::session(&pg.dsn).is_err());
    }
    Ok(())
}

#[test]
fn marker_upgrades_only_asynchronous_commits() -> Result<()> {
    let (_logs, pg) = db::start()?;
    let db = Pg::connect(&pg.dsn)?;
    db.exec("SET synchronous_commit=off")?;
    emit_marker(&db)?;
    assert_eq!(db.one("SHOW synchronous_commit", &[])?, json!(["off"]));
    for (mode, expected) in [("off", "on"), ("remote_apply", "remote_apply")] {
        db.transaction(|db| {
            db.one("SELECT set_config('synchronous_commit',$1,true)", &[mode])?;
            emit_marker(db)?;
            assert_eq!(db.one("SHOW synchronous_commit", &[])?, json!([expected]));
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn post_exit_ddl_refresh_and_retirement() -> Result<()> {
    let (_logs, pg, db) = common::installed()?;
    let dsn = &pg.dsn;
    db.exec(
        "UPDATE delivery_bridge.control SET phase='postgres_exit',slot_released=true;
         INSERT INTO public.route_plan VALUES ('A','west',1),('B',NULL,2)",
    )?;
    assert_eq!(pg_deliver(dsn, "old", "A")?["version"], 1);
    db.exec("SET session_replication_role=replica;
        ALTER TABLE public.route_plan ALTER stops TYPE bigint USING stops+9;
        ALTER TABLE public.route_plan DROP COLUMN route, ADD COLUMN route text DEFAULT 'new',ADD COLUMN planner_note text;
        ALTER TABLE public.route_plan ALTER id TYPE text COLLATE \"C\" USING ('new-'||id);
        RESET session_replication_role")?;
    assert_eq!(
        db.query(
            "SELECT id,route,stops FROM delivery_exit.route_plan ORDER BY id",
            &[]
        )?,
        vec![json!(["new-A", "new", 10]), json!(["new-B", "new", 11])]
    );
    assert_eq!(pg_deliver(dsn, "old", "A")?["version"], 1);
    assert_eq!(pg_deliver(dsn, "next", "new-A")?["version"], 1);
    assert!(
        db.exec("ALTER TABLE public.route_plan ALTER stops TYPE double precision")
            .is_err()
    );
    db.exec("UPDATE delivery_exit.route_plan SET stops=1 WHERE id='new-A'")?;
    let check = || {
        db.one(
            "SELECT xmin::text,stops FROM delivery_exit.route_plan WHERE id='new-A'",
            &[],
        )
    };
    setup(dsn)?;
    let restored = check()?;
    assert_eq!(restored[1], 10);
    setup(dsn)?;
    assert_eq!(check()?, restored);
    let ddl = Pg::connect(dsn)?;
    ddl.exec(
        "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT id FROM public.route_plan ORDER BY id",
    )?;
    db.exec("INSERT INTO public.route_plan (id,route,stops) VALUES ('late',NULL,5)")?;
    ddl.exec(
        "CREATE TABLE unrelated(n bigint); ALTER TABLE unrelated ALTER n TYPE bigint USING n+1",
    )?;
    assert!(
        ddl.exec("ALTER TABLE public.route_plan ALTER stops TYPE bigint USING stops+1")
            .is_err()
    );
    ddl.exec("ROLLBACK")?;
    assert_eq!(
        db.one(
            "SELECT stops FROM delivery_exit.route_plan WHERE id='late'",
            &[]
        )?[0],
        5
    );
    db.exec(
        "BEGIN; LOCK TABLE public.route_plan,delivery_exit.route_plan IN ACCESS EXCLUSIVE MODE;
        REVOKE INSERT,UPDATE,DELETE,TRUNCATE ON public.route_plan FROM delivery_planner;
        DROP TRIGGER delivery_plan_mirror ON public.route_plan;
        DROP TRIGGER delivery_plan_truncate ON public.route_plan;
        GRANT USAGE ON SCHEMA delivery_exit TO delivery_planner;
        GRANT SELECT,INSERT,UPDATE,DELETE,TRUNCATE ON delivery_exit.route_plan TO delivery_planner;
        COMMIT; SET ROLE delivery_planner",
    )?;
    db.exec("INSERT INTO delivery_exit.route_plan VALUES ('B','native',2)")?;
    assert!(setup(dsn).is_err());
    assert!(
        db.exec("UPDATE public.route_plan SET stops=10 WHERE id='new-A'")
            .is_err()
    );
    assert_eq!(
        db.one(
            "UPDATE delivery_exit.route_plan SET stops=3 WHERE id='B' RETURNING stops",
            &[]
        )?[0],
        3
    );
    assert_eq!(pg_deliver(dsn, "new", "B")?["version"], 1);
    Ok(())
}

#[test]
fn copy_history_and_authority_boundaries() -> Result<()> {
    let (logs, pg) = db::start()?;
    let node = common::node(logs.path())?;
    let f = node.client("operator", false)?;
    let dsn = &format!("{} client_encoding=LATIN1", pg.dsn);
    setup(dsn)?;
    let db = Pg::session(dsn)?;
    db.exec("INSERT INTO public.route_plan VALUES ('before',NULL,0)")?;
    let err = bootstrap(dsn, &f, false, &mut |event, _| {
        if event == "snapshot_exported" {
            bail!("disconnect")
        }
        Ok(())
    })
    .unwrap_err();
    assert_eq!(err.to_string(), "disconnect");
    assert_eq!(f.status()?["phase"], "empty");
    assert_eq!(status(dsn, &f)?["transfer_state"], "orphan_slot");
    assert!(bootstrap(dsn, &f, false, &mut |_, _| Ok(())).is_err());
    let refused=bootstrap(dsn,&f,true,&mut |event,_|{
        if event=="snapshot_exported"{
            db.exec("SET lock_timeout='2s'; TRUNCATE public.route_plan; INSERT INTO public.route_plan VALUES ('after','café',1)")?
        }
        Ok(())
    }).unwrap_err();
    assert!(refused.to_string().contains("TRUNCATE"), "{refused}");
    assert_eq!(f.status()?["phase"], "invalid");
    let rebuild = || bootstrap(dsn, &f, true, &mut |_, _| Ok(()));
    assert_eq!(rebuild()?["copy_rows"], 1);
    db.exec("COMMENT ON COLUMN public.route_plan.route IS 'Route assigned by planner'")?;
    assert_eq!(status(dsn, &f)?["current"], true);
    db.exec("SELECT pg_replication_origin_create('route_feed'); SELECT pg_replication_origin_session_setup('route_feed')")?;
    db.transaction(|db| {
        db.exec(
            "SELECT pg_replication_origin_xact_setup('0/1234',now());
        INSERT INTO public.route_plan VALUES ('star★','Tokyo 🚉',9223372036854775807)",
        )
    })?;
    db.exec("SELECT pg_replication_origin_session_reset()")?;
    assert_eq!(resume(dsn, &f, &mut |_, _| Ok(()))?["changes"], 1);
    let before = f.status()?;
    let mut seen = vec![];
    pages(&f, &before, "rows", |row| {
        seen.push(json!([row["id"], row["route"], row["stops"]]));
        Ok(())
    })?;
    assert!(seen.contains(&json!(["after", "café", "1"])));
    assert!(seen.contains(&json!(["star★", "Tokyo 🚉", "9223372036854775807"])));
    let (_alternate_logs, alternate) = db::start()?;
    assert!(matches!(
        resume(&alternate.dsn, &f, &mut |_, _| Ok(()))
            .unwrap_err()
            .downcast::<Refusal>()?,
        Refusal::DifferentSource(_)
    ));
    assert_eq!(f.status()?, before);
    db.exec("SET session_replication_role=replica; ALTER TABLE public.route_plan ALTER stops TYPE bigint USING (-stops); RESET session_replication_role")?;
    assert!(resume(dsn, &f, &mut |_, _| Ok(())).is_err());
    assert_eq!(f.status()?["phase"], "invalid");
    rebuild()?;
    db.exec("ALTER EVENT TRIGGER flower_plan_ddl ENABLE")?;
    assert_eq!(status(dsn, &f)?["transfer_state"], "SchemaMismatch");
    setup(dsn)?;
    assert!(resume(dsn, &f, &mut |_, _| Ok(())).is_err());
    rebuild()?;
    setup(dsn)?;
    assert_eq!(status(dsn, &f)?["current"], true);
    db.exec("UPDATE public.route_plan SET stops=22 WHERE id='after'")?;
    let race = resume(dsn, &f, &mut |event, slot| {
        if event == "before_start" {
            db.query(
                "SELECT * FROM pg_replication_slot_advance($1,pg_current_wal_flush_lsn())",
                &[delivery_connector::text(&slot["slot"])?],
            )?;
        }
        Ok(())
    })
    .unwrap_err();
    assert!(
        race.to_string().contains("ahead of durable target"),
        "{race}"
    );
    assert_eq!(f.status()?["phase"], "invalid");
    rebuild()?;
    let old = f.status()?;
    assert_eq!(old["adoption"], "");
    db.execute(
        "UPDATE delivery_bridge.control SET phase='adopting',adoption=$1",
        &[delivery_connector::text(&old["generation"])?],
    )?;
    db.exec("TRUNCATE public.route_plan")?;
    assert!(resume(dsn, &f, &mut |_, _| Ok(())).is_err());
    rebuild()?;
    let after = f.status()?;
    assert_ne!(after["generation"], old["generation"]);
    assert_eq!(after["adoption"], old["generation"]);
    assert_eq!(status(dsn, &f)?["current"], true);
    Ok(())
}

struct Follower(std::process::Child);
impl Drop for Follower {
    fn drop(&mut self) {
        if self.0.try_wait().ok() == Some(None) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}
impl Follower {
    fn until(
        &mut self,
        db: &Pg,
        mut check: impl FnMut(&serde_json::Value) -> bool,
    ) -> Result<serde_json::Value> {
        use std::time::{Duration, Instant};
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(exit) = self.0.try_wait()? {
                let diagnostic = match self.0.stderr.take() {
                    Some(stderr) => std::io::read_to_string(stderr)?,
                    None => String::new(),
                };
                bail!("follower exited early: {exit}: {diagnostic}")
            }
            let slot=db.one("SELECT active_pid,confirmed_flush_lsn::text,stat.reply_time::text
                FROM pg_replication_slots slot LEFT JOIN pg_stat_replication stat ON stat.pid=slot.active_pid
                WHERE slot.slot_name LIKE 'flower_delivery_v1_%'",&[])?;
            if check(&slot) {
                return Ok(slot);
            }
            if Instant::now() > deadline {
                bail!("timed out sampling follower {slot}")
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }
    fn finish(&mut self) -> Result<std::process::ExitStatus> {
        use std::time::{Duration, Instant};
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if let Some(exit) = self.0.try_wait()? {
                return Ok(exit);
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        bail!("timed out waiting for follower")
    }
}

#[test]
fn follow_keepalive_restart_and_schema_change() -> Result<()> {
    use delivery_connector::logical::lsn;
    use std::{fs, process::Stdio};
    let (logs, pg, db) = common::installed()?;
    let node = common::node(logs.path())?;
    let f = node.client("operator", false)?;
    let dsn = &pg.dsn;
    db.exec("ALTER SYSTEM SET wal_sender_timeout='2s'")?;
    db.exec("SELECT pg_reload_conf(); CREATE TABLE unrelated(n integer)")?;
    let initial = bootstrap(dsn, &f, false, &mut |_, _| Ok(()))?["position"].take();
    let archive = logs.path().join("archive");
    fs::create_dir(&archive)?;
    let start = || -> Result<(Follower, serde_json::Value)> {
        // A sender from bootstrap or resume can still own the slot briefly
        // after its client returns. Observe a new backend before sampling it.
        let previous = db.one(
            "SELECT active_pid FROM pg_replication_slots WHERE slot_name LIKE 'flower_delivery_v1_%'",
            &[],
        )?[0]
            .take();
        let child = node
            .command(std::path::Path::new(env!(
                "CARGO_BIN_EXE_delivery-connector"
            )))
            .args(["inbound", "follow"])
            .env("PG_DSN", dsn)
            .env("DELIVERY_ARCHIVE_DIR", &archive)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let mut follower = Follower(child);
        let pid = follower.until(&db, |s| !s[0].is_null() && s[0] != previous)?[0].take();
        Ok((follower, pid))
    };
    let (mut follower, initial_pid) = start()?;
    db.exec("INSERT INTO unrelated VALUES (1)")?;
    assert!(lsn(&db.one("SELECT pg_current_wal_insert_lsn()::text", &[])?[0])? > lsn(&initial)?);
    let reply = follower.until(&db, |s| !s[2].is_null())?[2].take();
    let sample = follower.until(&db, |s| !s[2].is_null() && s[2] != reply)?;
    assert_eq!(sample[1], initial);
    assert_eq!(f.status()?["position"], initial);
    assert_eq!(status(dsn, &f)?["transfer_state"], "busy");
    follower.0.kill()?;
    follower.finish()?;
    resume(dsn, &f, &mut |_, _| Ok(()))?;
    let (mut follower, next) = start()?;
    assert_ne!(initial_pid, next);
    db.exec("INSERT INTO public.route_plan VALUES ('A','north',1),('B',NULL,2)")?;
    let noise = lsn(&db.one(
        "SELECT pg_logical_emit_message(false,'unrelated',repeat('x',100000))::text",
        &[],
    )?[0])?;
    assert_eq!(
        follower.until(&db, |s| lsn(&s[1]).is_ok_and(|pos| pos >= noise))?[0],
        next
    );
    assert_eq!(
        // SAFETY: the PID is held by our own unreaped follower process.
        unsafe { libc::kill(follower.0.id() as i32, libc::SIGTERM) },
        0
    );
    assert!(follower.finish()?.success());
    let report: serde_json::Value = serde_json::from_reader(follower.0.stdout.take().unwrap())?;
    assert_eq!(report["changes"], 2);
    assert!(lsn(&report["position"])? >= noise);
    assert_eq!(f.status()?["position"], report["position"]);
    let mut ids = vec![];
    for file in fs::read_dir(archive.clone())? {
        let file = file?.path();
        if !file.is_file() {
            continue;
        }
        for line in fs::read_to_string(file)?.lines() {
            let entry: serde_json::Value = serde_json::from_str(line)?;
            if let Some(key) = entry["change"]["id"].as_str() {
                ids.push(key.to_string())
            }
        }
    }
    assert_eq!(ids, ["A", "B"]);
    let (mut follower, _) = start()?;
    db.exec("ALTER TABLE public.route_plan ALTER stops TYPE bigint USING stops+1")?;
    assert_eq!(follower.finish()?.code(), Some(1));
    let diagnostic: serde_json::Value = serde_json::from_reader(follower.0.stderr.take().unwrap())?;
    assert_eq!(diagnostic["error"], "SchemaMismatch");
    assert_eq!(f.status()?["phase"], "invalid");
    assert_eq!(
        bootstrap(dsn, &f, true, &mut |_, _| Ok(()))?["copy_rows"],
        2
    );
    Ok(())
}
