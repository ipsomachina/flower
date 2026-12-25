mod common;
mod db;
use anyhow::{Result, bail};
use delivery_connector::{flower::Flower, inbound, outbound::*, pg::Pg, text};
use serde_json::json;
use std::time::{Duration, Instant};
use tempfile::tempdir;

#[test]
fn setup_cannot_reopen_lost_authority() -> Result<()> {
    let (_logs, pg, db) = common::installed()?;
    let dsn = &pg.dsn;
    db.exec("UPDATE delivery_bridge.control SET phase='flower',adoption='original'; TRUNCATE delivery_bridge.control")?;
    assert!(control(dsn).is_err());
    assert!(setup(dsn).is_err());
    assert!(
        db.query("SELECT phase FROM delivery_bridge.control", &[])?
            .is_empty()
    );
    db.exec("DROP TABLE delivery_bridge.control")?;
    assert!(setup(dsn).is_err());
    Ok(())
}

#[test]
fn only_original_target_can_finish_interrupted_adoption() -> Result<()> {
    let (logs, pg, db) = common::installed()?;
    let other_logs = tempdir()?;
    let dsn = &pg.dsn;
    db.exec("INSERT INTO route_plan VALUES ('X',NULL,0)")?;
    let node = common::node(logs.path())?;
    let other_node = common::node(other_logs.path())?;
    let original = node.client("operator", false)?;
    let app = node.client("delivery", false)?;
    let other = other_node.client("operator", false)?;
    inbound::bootstrap(dsn, &other, false, &mut |_, _| Ok(()))?;
    let before = other.status()?;
    inbound::bootstrap(dsn, &original, true, &mut |_, _| Ok(()))?;
    let generation = original.status()?["generation"].take();
    // Simulate a lost response after binding, while the old writer remains active.
    original.mutate(
        "import_receipts",
        json!({"generation":generation,"adoption":generation,"receipts":[]}),
    )?;
    assert_eq!(control(dsn)?["phase"], "postgres");
    let prior = pg_deliver(dsn, "during-prepare", "X")?;
    db.exec("CREATE DATABASE rerouted")?;
    let alternate = format!("{dsn} dbname=rerouted");
    setup(&alternate)?;
    assert!(adopt(&alternate, &original).is_err());
    assert_eq!(control(&alternate)?["phase"], "postgres");
    assert_eq!(original.status()?["authority"], "postgres");
    db.exec("CREATE FUNCTION public.keep_writer() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN OLD; END';
        CREATE TRIGGER keep_writer BEFORE UPDATE ON delivery_bridge.control FOR EACH ROW EXECUTE FUNCTION public.keep_writer()")?;
    assert!(adopt(dsn, &original).is_err());
    assert_eq!(original.status()?["authority"], "postgres");
    assert_eq!(control(dsn)?["phase"], "postgres");
    db.exec("DROP TRIGGER keep_writer ON delivery_bridge.control")?;
    let err = adopt_with_hook(dsn, &original, || bail!("lost enable reply")).unwrap_err();
    assert_eq!(err.to_string(), "lost enable reply");
    let gate = control(dsn)?;
    assert_eq!(gate["phase"], "adopting");
    let accepted = app.mark("X", "original")?;
    assert_eq!(accepted["version"], 2);
    assert!(
        app.mark("other-delivery", "original")
            .unwrap_err()
            .to_string()
            .contains("COMMAND_CONFLICT")
    );
    let slot = || {
        db.one(
            "SELECT slot_name,restart_lsn,confirmed_flush_lsn FROM pg_replication_slots",
            &[],
        )
    };
    let progress = slot()?;
    assert!(adopt(dsn, &other).is_err());
    assert!(inbound::bootstrap(dsn, &other, true, &mut |_, _| Ok(())).is_err());
    assert_eq!(slot()?, progress);
    assert_eq!(other.status()?, before);
    assert_eq!(control(dsn)?, gate);
    assert_eq!(adopt(dsn, &original)?["phase"], "flower");
    for r in [prior, accepted] {
        assert_eq!(app.mark("X", text(&r["command_id"])?)?, r)
    }
    Ok(())
}

#[test]
fn completed_exit_uses_locked_database_with_flower_stopped() -> Result<()> {
    let (logs, pg) = db::start()?;
    let dsn = &pg.dsn;
    let db = Pg::session(dsn)?;
    db.exec("CREATE DATABASE other")?;
    let other = format!("{dsn} dbname=other");
    setup(dsn)?;
    setup(&other)?;
    db.exec("UPDATE delivery_bridge.control SET phase='postgres_exit',slot_released=true")?;
    let offline = Flower::new("http://127.0.0.1:0", "operator", "")?;
    assert_eq!(
        cutover(dsn, &offline, logs.path(), || Ok(()))?["phase"],
        "postgres_exit"
    );
    assert!(cutover(&other, &offline, logs.path(), || Ok(())).is_err());
    Ok(())
}

#[test]
fn byte_exact_receipts_with_caller_collation() -> Result<()> {
    let (_logs, _pg, db) = common::installed()?;
    db.exec("INSERT INTO route_plan VALUES ('X',NULL,0),('x',NULL,0)")?;
    let mark = |cmd, id| {
        db.one(
            r#"SELECT * FROM delivery_bridge.mark($1 COLLATE "POSIX",$2 COLLATE "POSIX")"#,
            &[cmd, id],
        )
    };
    assert_eq!(mark("one", "X")?, json!(["one", "X", 1]));
    assert_eq!(mark("one", "X")?, json!(["one", "X", 1]));
    assert_eq!(mark("ONE", "x")?, json!(["ONE", "x", 1]));
    assert!(mark("one", "x").is_err());
    db.exec("UPDATE delivery_bridge.control SET phase='flower',adoption='A'")?;
    let event = |key| {
        db.one(r#"SELECT delivery_bridge.apply_event($1 COLLATE "POSIX",$2 COLLATE "POSIX",$3 COLLATE "POSIX",2)"#,&[key,"two","X"])
    };
    assert_eq!(event("A")?[0], "applied");
    assert_eq!(event("A")?[0], "duplicate");
    assert!(event("a").is_err());
    Ok(())
}

#[test]
fn replica_planner_and_direct_commit_policy() -> Result<()> {
    let (_logs, pg, db) = common::installed()?;
    let epoch = || db.one("SELECT epoch FROM delivery_bridge.plan_schema_epoch", &[]);
    let before = epoch()?;
    setup(&pg.dsn)?;
    assert_eq!(epoch()?, before);
    db.exec("UPDATE delivery_bridge.control SET phase='flower',adoption='A'; SET synchronous_commit=off")?;
    db.transaction(|db|{
        db.exec("SET LOCAL ROLE delivery_worker; SELECT delivery_bridge.apply_event('A','accepted','key',1)")?;
        assert_eq!(db.one("SHOW synchronous_commit",&[])?[0],"on");Ok(())
    })?;
    assert_eq!(db.one("SHOW synchronous_commit", &[])?[0], "off");
    db.transaction(|db|{
        db.exec("UPDATE delivery_bridge.control SET phase='postgres_exit'; SET LOCAL session_replication_role=replica;
           INSERT INTO public.route_plan VALUES ('key','old',1),('remove',NULL,0);
           UPDATE public.route_plan SET route='new' WHERE id='key'; DELETE FROM public.route_plan WHERE id='remove'")?;
        assert_eq!(db.one("SELECT id,route FROM delivery_exit.route_plan",&[])?,json!(["key","new"]));Ok(())
    })?;
    db.transaction(|db| {
        db.exec(
            "SET LOCAL ROLE delivery_client; SELECT * FROM delivery_bridge.mark('next','key')",
        )?;
        assert_eq!(db.one("SHOW synchronous_commit", &[])?[0], "on");
        Ok(())
    })?;
    db.exec("SET session_replication_role=replica; TRUNCATE public.route_plan")?;
    assert!(
        db.query("SELECT id FROM delivery_exit.route_plan", &[])?
            .is_empty()
    );
    Ok(())
}

#[test]
fn keeps_application_constraints_on_source() -> Result<()> {
    let (_logs, pg) = db::start()?;
    let db = Pg::session(&pg.dsn)?;
    db.exec(
        r#"CREATE TABLE public.route_plan(
        id text COLLATE "C" PRIMARY KEY CHECK(octet_length(id) BETWEEN 1 AND 100),
        route text UNIQUE CHECK(octet_length(route)<=16384),
        stops bigint NOT NULL CONSTRAINT early_limit CHECK(stops>=0))"#,
    )?;
    setup(&pg.dsn)?;
    db.exec(
        "ALTER TABLE public.route_plan DROP CONSTRAINT early_limit;
        UPDATE delivery_bridge.control SET phase='postgres_exit';
        SET ROLE delivery_planner;
        INSERT INTO public.route_plan VALUES ('A','west',-1); RESET ROLE",
    )?;
    assert_eq!(
        db.one("SELECT * FROM delivery_exit.route_plan", &[])?,
        json!(["A", "west", -1])
    );
    Ok(())
}

#[test]
fn exit_mirrors_cascading_planner_triggers() -> Result<()> {
    let (_logs, pg, db) = common::installed()?;
    db.exec("UPDATE delivery_bridge.control SET phase='postgres_exit';
        CREATE FUNCTION public.assign_route() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP='TRUNCATE' THEN INSERT INTO public.route_plan VALUES ('default',NULL,0);
            ELSIF TG_OP='DELETE' THEN INSERT INTO public.route_plan VALUES (OLD.id,'reused',42);
            ELSIF NEW.route='assign' THEN UPDATE public.route_plan SET id=NEW.id||'-assigned',route=NULL WHERE id=NEW.id;
            END IF;
            RETURN NULL;
        END $$;
        CREATE TRIGGER assign_route AFTER INSERT OR UPDATE OR DELETE ON public.route_plan
            FOR EACH ROW EXECUTE FUNCTION public.assign_route();
        CREATE TRIGGER assign_defaults AFTER TRUNCATE ON public.route_plan
            FOR EACH STATEMENT EXECUTE FUNCTION public.assign_route()")?;
    for (sql, expected) in [
        (
            "INSERT INTO route_plan VALUES ('A','assign',1)",
            json!(["A-assigned", null, 1]),
        ),
        (
            "UPDATE route_plan SET id='B',route='assign'",
            json!(["B-assigned", null, 1]),
        ),
        (
            "DELETE FROM route_plan",
            json!(["B-assigned", "reused", 42]),
        ),
        ("TRUNCATE route_plan", json!(["default", null, 0])),
    ] {
        db.transaction(|db| {
            db.exec("SET LOCAL ROLE delivery_planner")?;
            db.exec(sql)
        })?;
        for schema in ["public", "delivery_exit"] {
            assert_eq!(
                db.one(
                    &format!("SELECT id,route,stops FROM {schema}.route_plan"),
                    &[]
                )?,
                expected
            );
        }
    }
    assert_eq!(pg_deliver(&pg.dsn, "after-reset", "default")?["version"], 1);
    Ok(())
}

#[test]
fn concurrent_delivery_remains_visible() -> Result<()> {
    let (_logs, pg, db) = common::installed()?;
    db.exec("UPDATE delivery_bridge.control SET phase='postgres_exit'; INSERT INTO route_plan VALUES ('route','old',1);
        BEGIN; UPDATE route_plan SET route='new' WHERE id='route'")?;
    let dsn = pg.dsn.clone();
    let (tx, rx) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || -> Result<_> {
        let app = Pg::session(&dsn)?;
        tx.send(app.one("SELECT pg_backend_pid()", &[])?[0].to_string())?;
        app.one("SELECT * FROM delivery_bridge.mark('arrival','route')", &[])
    });
    let pid = rx.recv_timeout(Duration::from_secs(5))?;
    let start = Instant::now();
    while !writer.is_finished()
        && db.one("SELECT cardinality(pg_blocking_pids($1))", &[&pid])?[0] == 0
    {
        if start.elapsed() > Duration::from_secs(5) {
            bail!("delivery did not encounter concurrent update")
        }
        std::thread::sleep(Duration::from_millis(5))
    }
    db.exec("COMMIT")?;
    assert_eq!(writer.join().unwrap()?, json!(["arrival", "route", 1]));
    assert_eq!(pg_deliver(&pg.dsn, "arrival", "route")?["version"], 1);
    assert_eq!(
        pg_deliver(
            &format!("{} client_encoding=LATIN1", pg.dsn),
            "delivered📦",
            "route"
        )?,
        json!({"command_id":"delivered📦","id":"route","version":2})
    );
    Ok(())
}
