use super::*;
use crate::{processes::postgres, rehearsal::provision};

#[test]
fn verifies_both_private_schemas_and_the_installed_rows() -> Result<()> {
    let logs = tempfile::tempdir()?;
    let pg = postgres(logs.path())?;
    let admin = Pg::session(&pg.dsn)?;
    let connections = provision(&pg.dsn)?;
    let operator = &connections.operator;
    admin.exec("INSERT INTO route_plan VALUES ('X',NULL,1);
        UPDATE delivery_bridge.control SET phase='verified';
        CREATE FUNCTION public.skip_install() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END'")?;
    let source = inbound::validate_source(&admin, &json!({"source":""}))?.identity;
    let state =
        json!({"source":source,"generation":"A","snapshot":"0/1","position":"0/2","serial":1});
    let receipt = json!({"id":"X","version":1,"command_id":"known"});
    let path = logs.path().join("frozen.jsonl");
    let digest = logical::snapshot(&path, &state, |writer| {
        writer.row(&extend(receipt.clone(), json!({"route":null,"stops":"1"})))?;
        writer.receipt(&receipt)
    })?;
    logical::load(operator, &path)?;
    for (damage, repair) in [
        (
            "ALTER TABLE delivery_exit.receipts SET UNLOGGED",
            "ALTER TABLE delivery_exit.receipts SET LOGGED",
        ),
        (
            "ALTER TABLE delivery_exit.route_plan ALTER stops TYPE double precision",
            "ALTER TABLE delivery_exit.route_plan ALTER stops TYPE bigint",
        ),
        (
            r#"ALTER TABLE delivery_exit.receipts ALTER command_id TYPE text COLLATE "POSIX""#,
            r#"ALTER TABLE delivery_exit.receipts ALTER command_id TYPE text COLLATE "C""#,
        ),
        (
            "ALTER TABLE delivery_exit.effects DROP CONSTRAINT effects_pkey",
            "ALTER TABLE delivery_exit.effects ADD PRIMARY KEY(id)",
        ),
        (
            "CREATE TRIGGER skip_future BEFORE INSERT ON delivery_exit.receipts FOR EACH ROW WHEN (NEW.command_id='next') EXECUTE FUNCTION public.skip_install()",
            "DROP TRIGGER skip_future ON delivery_exit.receipts",
        ),
        (
            "CREATE CONSTRAINT TRIGGER deferred AFTER INSERT ON delivery_exit.effects DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.skip_install()",
            "DROP TRIGGER deferred ON delivery_exit.effects",
        ),
        (
            "CREATE RULE skip AS ON INSERT TO delivery_exit.effects DO INSTEAD NOTHING",
            "DROP RULE skip ON delivery_exit.effects",
        ),
        (
            "ALTER TABLE delivery_bridge.receipts ENABLE ROW LEVEL SECURITY",
            "ALTER TABLE delivery_bridge.receipts DISABLE ROW LEVEL SECURITY",
        ),
    ] {
        admin.exec(damage)?;
        let error = install(operator, &state, &digest, |_| Ok(())).unwrap_err();
        assert!(
            error.to_string().contains("incompatible private"),
            "{error}"
        );
        assert_eq!(control(operator)?["phase"], "verified");
        admin.exec(repair)?;
    }
    for (change, expected) in [
        (
            "INSERT INTO delivery_exit.receipts VALUES ('extra','X',2)",
            "receipts differs",
        ),
        (
            "UPDATE delivery_exit.effects SET version=2 WHERE id='X'",
            "effects differs",
        ),
        (
            "UPDATE delivery_bridge.control SET adoption='different'",
            "authority record changed",
        ),
    ] {
        let error = install(&pg.dsn, &state, &digest, |db| db.exec(change)).unwrap_err();
        assert!(error.to_string().contains(expected), "{error}");
        assert_eq!(control(operator)?["phase"], "verified");
    }
    admin.exec(
        "ALTER TABLE delivery_stage.receipts ENABLE ROW LEVEL SECURITY;
        ALTER TABLE delivery_stage.receipts FORCE ROW LEVEL SECURITY",
    )?;
    assert!(install(operator, &state, &digest, |_| Ok(())).is_err());
    assert_eq!(control(operator)?["phase"], "verified");
    admin.exec("ALTER TABLE delivery_stage.receipts DISABLE ROW LEVEL SECURITY")?;
    install(operator, &state, &digest, |_| Ok(()))?;
    assert_eq!(pg_deliver(&pg.dsn, "known", "X")?, receipt);
    assert_eq!(pg_deliver(&pg.dsn, "next", "X")?["version"], 2);
    Ok(())
}

#[test]
fn install_accounts_for_commit_immediately_before_final_lock() -> Result<()> {
    let logs = tempfile::tempdir()?;
    let pg = postgres(logs.path())?;
    let dsn = &pg.dsn;
    let admin = Pg::session(dsn)?;
    setup(dsn)?;
    admin.exec(
        "INSERT INTO route_plan VALUES ('route','old',1);
        UPDATE delivery_bridge.control SET phase='verified';
        ALTER ROLE rehearsal SET default_transaction_isolation='repeatable read';
        ALTER ROLE rehearsal SET synchronous_commit='off'",
    )?;
    let raw = Pg::connect(dsn)?;
    assert_eq!(
        raw.one("SHOW transaction_isolation", &[])?[0],
        "repeatable read"
    );
    assert_eq!(raw.one("SHOW synchronous_commit", &[])?[0], "off");
    let source = inbound::validate_source(&admin, &json!({"source":""}))?.identity;
    let state =
        json!({"source":source,"generation":"A","snapshot":"0/1","position":"0/2","serial":0});
    let path = logs.path().join("frozen.jsonl");
    let digest = logical::snapshot(&path, &state, |writer| {
        writer.row(&json!({"id":"route","route":"old","stops":"1","version":0,"command_id":null}))
    })?;
    logical::load(dsn, &path)?;
    install(dsn, &state, &digest, |db| {
        admin.exec("UPDATE public.route_plan SET route='new' WHERE id='route'; INSERT INTO public.route_plan VALUES ('late',NULL,2)")?;
        assert_eq!(db.one("SHOW synchronous_commit", &[])?[0], "on");
        Ok(())
    })?;
    assert_eq!(control(dsn)?["phase"], "postgres_exit");
    assert_eq!(
        admin.query(
            "SELECT id,route,stops FROM delivery_exit.route_plan ORDER BY id",
            &[]
        )?,
        vec![json!(["late", null, 2]), json!(["route", "new", 1])]
    );
    Ok(())
}
