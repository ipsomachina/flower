-- Install once as an administrator after setup.sql. PostgreSQL 17 does not
-- publish DDL through pgoutput. Keep a durable, per-domain schema epoch even
-- if a publication/shape change is undone while the consumer is disconnected.
-- ALTER PUBLICATION ... DROP TABLE can have no collected command object in
-- ddl_command_end. Compare the effective catalog profile on every publication
-- DDL, including membership removals. Other publications do not change it.
CREATE OR REPLACE FUNCTION delivery_bridge.supported_plan_publication() RETURNS oid
LANGUAGE sql STABLE SET search_path=pg_catalog AS $$
    SELECT p.oid FROM pg_publication p
    WHERE p.pubname='flower_delivery_plan' AND NOT p.puballtables AND NOT p.pubviaroot
      AND p.pubinsert AND p.pubupdate AND p.pubdelete AND p.pubtruncate
      AND NOT EXISTS (SELECT FROM pg_publication_namespace n WHERE n.pnpubid=p.oid)
      AND (SELECT count(*) FROM pg_publication_rel r WHERE r.prpubid=p.oid)=1
      AND EXISTS (SELECT FROM pg_publication_rel r WHERE r.prpubid=p.oid
                  AND r.prrelid=to_regclass('public.route_plan')
                  AND r.prqual IS NULL AND r.prattrs IS NULL)
$$;

CREATE TABLE IF NOT EXISTS delivery_bridge.plan_schema_epoch (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    epoch bigint NOT NULL DEFAULT 0,
    relation_oid oid NOT NULL,
    publication_oid oid NOT NULL,
    supported_oid oid
);
INSERT INTO delivery_bridge.plan_schema_epoch (relation_oid, publication_oid, supported_oid)
SELECT 'public.route_plan'::regclass, oid, delivery_bridge.supported_plan_publication()
FROM pg_publication WHERE pubname='flower_delivery_plan'
ON CONFLICT DO NOTHING;

-- Both native handback and later source DDL hold a local planning write lock.
-- Matching rows need neither row locks nor the WAL of a no-op conflict update.
CREATE OR REPLACE FUNCTION delivery_bridge.merge_exit_plans()
RETURNS TABLE(removed bigint, changed bigint)
LANGUAGE sql VOLATILE SET search_path=pg_catalog SET row_security=off AS $$
    WITH changes AS (
        MERGE INTO delivery_exit.route_plan e USING public.route_plan p ON e.id=p.id COLLATE "C"
        WHEN MATCHED AND (e.route COLLATE "C",e.stops) IS DISTINCT FROM (p.route COLLATE "C",p.stops)
            THEN UPDATE SET route=p.route,stops=p.stops
        WHEN NOT MATCHED BY TARGET THEN INSERT (id,route,stops) VALUES (p.id,p.route,p.stops)
        WHEN NOT MATCHED BY SOURCE THEN DELETE
        RETURNING merge_action() AS action
    ) SELECT count(*) FILTER (WHERE action='DELETE'),count(*) FILTER (WHERE action<>'DELETE') FROM changes
$$;
REVOKE ALL ON FUNCTION delivery_bridge.merge_exit_plans() FROM PUBLIC;

CREATE OR REPLACE FUNCTION delivery_bridge.refresh_exit_after_ddl() RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog SET row_security=off AS $$
DECLARE
    mode text;
    source oid;
BEGIN
    SELECT phase INTO STRICT mode FROM delivery_bridge.control WHERE singleton FOR SHARE;
    IF mode <> 'postgres_exit' THEN RETURN; END IF;
    SELECT relation_oid INTO STRICT source FROM delivery_bridge.plan_schema_epoch WHERE singleton;
    IF NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid=source AND tgname='delivery_plan_mirror') THEN
        RETURN; -- The independent application has retired the original planning endpoint.
    END IF;
    IF current_setting('transaction_isolation') NOT IN ('read committed','read uncommitted') THEN
        RAISE EXCEPTION 'Run source plan DDL in READ COMMITTED so the exit copy sees concurrent planning commits';
    END IF;
    IF source IS DISTINCT FROM to_regclass('public.route_plan')::oid THEN
        RAISE EXCEPTION 'Retire the original planning endpoint before renaming its table';
    END IF;
    LOCK TABLE public.route_plan IN SHARE ROW EXCLUSIVE MODE;
    -- Allow extra planning fields. Check the three mirrored columns before any
    -- implicit cast in MERGE could silently narrow a value in the exit table.
    IF NOT EXISTS (
        SELECT FROM pg_class c JOIN pg_attribute a ON a.attrelid=c.oid AND a.attname='id'
        JOIN pg_index i ON i.indrelid=c.oid AND i.indisprimary
        WHERE c.oid=source AND c.relkind='r' AND c.relpersistence='p' AND NOT c.relrowsecurity
          AND NOT EXISTS (SELECT FROM pg_inherits WHERE source IN (inhparent,inhrelid))
          AND a.atttypid='text'::regtype AND a.attcollation='pg_catalog."C"'::regcollation
          AND i.indnkeyatts=1 AND i.indkey[0]=a.attnum AND i.indimmediate
          AND EXISTS (SELECT FROM pg_attribute r JOIN pg_collation col ON col.oid=r.attcollation
                      WHERE r.attrelid=source AND r.attname='route' AND r.atttypid='text'::regtype
                        AND col.collisdeterministic)
          AND EXISTS (SELECT FROM pg_attribute WHERE attrelid=source AND attname='stops'
                      AND atttypid='bigint'::regtype AND attnotnull)
    ) THEN
        RAISE EXCEPTION 'Keep the delivery planning key and v1 column types, or retire the original planning endpoint';
    END IF;
    PERFORM delivery_bridge.merge_exit_plans();
END $$;
REVOKE ALL ON FUNCTION delivery_bridge.refresh_exit_after_ddl() FROM PUBLIC;

CREATE OR REPLACE FUNCTION delivery_bridge.note_plan_ddl() RETURNS event_trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE
    changed boolean;
    version bigint;
BEGIN
    -- COMMENT reports the planning relation/publication as its command object.
    -- Editing a description cannot change the contents of the logical stream.
    IF TG_TAG = 'COMMENT' THEN RETURN; END IF;
    IF TG_EVENT = 'sql_drop' THEN
        SELECT EXISTS (
            SELECT FROM pg_event_trigger_dropped_objects() d, delivery_bridge.plan_schema_epoch w
            WHERE (d.classid='pg_class'::regclass AND d.objid=w.relation_oid)
               OR (d.classid='pg_publication'::regclass AND d.objid=w.publication_oid)
        ) INTO changed;
    ELSE
        SELECT EXISTS (
            SELECT FROM pg_event_trigger_ddl_commands() d, delivery_bridge.plan_schema_epoch w
            WHERE (d.classid='pg_class'::regclass AND
                   (d.objid=w.relation_oid OR EXISTS
                       (SELECT FROM pg_inherits WHERE inhparent=w.relation_oid AND inhrelid=d.objid)))
               OR (d.classid='pg_publication'::regclass AND
                   (d.objid=w.publication_oid OR d.object_identity='flower_delivery_plan'))
        ) INTO changed;
    END IF;
    IF TG_TAG IN ('ALTER PUBLICATION','CREATE PUBLICATION','DROP PUBLICATION') THEN
        changed := changed OR (SELECT supported_oid IS DISTINCT FROM
                                     delivery_bridge.supported_plan_publication()
                               FROM delivery_bridge.plan_schema_epoch);
    END IF;
    IF changed THEN
        -- ALTER ... USING and fast defaults can change every projected row
        -- without firing the row mirror. Refresh only after all subcommands.
        IF TG_EVENT='ddl_command_end' AND TG_TAG IN ('ALTER TABLE','CREATE TABLE','ALTER TYPE') THEN
            PERFORM delivery_bridge.refresh_exit_after_ddl();
        END IF;
        UPDATE delivery_bridge.plan_schema_epoch SET epoch=epoch+1,
            supported_oid=delivery_bridge.supported_plan_publication(),
            publication_oid=COALESCE((SELECT oid FROM pg_publication
                                      WHERE pubname='flower_delivery_plan'),publication_oid)
        RETURNING epoch INTO STRICT version;
        -- A connected reader stops at this commit before applying anything
        -- after the DDL. Offline readers compare the epoch before resuming.
        PERFORM pg_logical_emit_message(true,'flower.domain.ddl.v1',version::text);
    END IF;
END $$;
REVOKE ALL ON FUNCTION delivery_bridge.note_plan_ddl() FROM PUBLIC;

DO $$
DECLARE
    version bigint;
BEGIN
    IF NOT EXISTS (SELECT FROM pg_event_trigger WHERE evtname='flower_plan_ddl') THEN
        CREATE EVENT TRIGGER flower_plan_ddl ON ddl_command_end
            EXECUTE FUNCTION delivery_bridge.note_plan_ddl();
    END IF;
    IF NOT EXISTS (SELECT FROM pg_event_trigger WHERE evtname='flower_plan_drop') THEN
        CREATE EVENT TRIGGER flower_plan_drop ON sql_drop
            EXECUTE FUNCTION delivery_bridge.note_plan_ddl();
    END IF;
    -- Migration and subscriber sessions can run with session_replication_role
    -- set to replica. DDL there must fence exactly the same stream. A prior
    -- origin-only installation cannot attest to its intervening history.
    IF EXISTS (SELECT FROM pg_event_trigger WHERE evtname IN ('flower_plan_ddl','flower_plan_drop')
               AND evtenabled <> 'A') THEN
        ALTER EVENT TRIGGER flower_plan_ddl ENABLE ALWAYS;
        ALTER EVENT TRIGGER flower_plan_drop ENABLE ALWAYS;
        UPDATE delivery_bridge.plan_schema_epoch SET epoch=epoch+1
            RETURNING epoch INTO STRICT version;
        PERFORM pg_logical_emit_message(true,'flower.domain.ddl.v1',version::text);
    END IF;
END $$;

-- Upgrading a completed handback also repairs an earlier unobserved table rewrite.
SELECT delivery_bridge.refresh_exit_after_ddl();
