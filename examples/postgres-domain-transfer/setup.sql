-- Run once as the database owner. The three roles are NOLOGIN group roles.
DO $$
BEGIN
    IF current_setting('server_version_num')::integer / 10000 <> 17
       OR current_setting('server_encoding') <> 'UTF8' THEN
        RAISE EXCEPTION 'This profile requires PostgreSQL 17 with UTF8 encoding';
    END IF;
    IF current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on' THEN
        RAISE EXCEPTION 'Durable transfer requires fsync=on and full_page_writes=on';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='delivery_worker') THEN
        CREATE ROLE delivery_worker;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='delivery_client') THEN
        CREATE ROLE delivery_client;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='delivery_planner') THEN
        CREATE ROLE delivery_planner;
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS public.route_plan (
    id text COLLATE "C" PRIMARY KEY CHECK (octet_length(id) BETWEEN 1 AND 100),
    route text CHECK (octet_length(route) <= 16384),
    stops bigint NOT NULL
);
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname='flower_delivery_plan') THEN
        CREATE PUBLICATION flower_delivery_plan FOR TABLE public.route_plan;
    END IF;
END $$;

CREATE SCHEMA IF NOT EXISTS delivery_bridge;
CREATE SCHEMA IF NOT EXISTS delivery_exit;
-- Only a newly created gate can default to PostgreSQL authority. An existing
-- table with a missing record may have lost a committed Flower fence.
DO $$
BEGIN
    IF to_regclass('delivery_bridge.control') IS NULL THEN
        IF EXISTS (SELECT FROM pg_class WHERE relnamespace IN
                   ('delivery_bridge'::regnamespace,'delivery_exit'::regnamespace)) THEN
            RAISE EXCEPTION 'Missing delivery authority table; recover the original control state before setup';
        END IF;
        CREATE TABLE delivery_bridge.control (
            singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
            phase text NOT NULL CHECK (phase IN ('postgres','adopting','flower','exiting','verified','postgres_exit')),
            proof jsonb,
            slot_released boolean NOT NULL DEFAULT false,
            fenced_at timestamptz,
            opened_at timestamptz,
            adoption text
        );
        INSERT INTO delivery_bridge.control (phase) VALUES ('postgres');
    ELSE
        IF NOT EXISTS (SELECT FROM delivery_bridge.control WHERE singleton) THEN
            RAISE EXCEPTION 'Missing delivery authority record; recover the original control state before setup';
        END IF;
        IF EXISTS (SELECT FROM delivery_bridge.control WHERE singleton AND phase='postgres_exit') THEN
            -- Retirement locks this table before changing the grants and dropping
            -- the mirror. Hold the same lock through setup and any exit refresh.
            LOCK TABLE ONLY public.route_plan IN SHARE ROW EXCLUSIVE MODE;
            IF (SELECT count(*) FROM pg_trigger WHERE tgrelid='public.route_plan'::regclass
                AND tgname IN ('delivery_plan_mirror','delivery_plan_truncate')) <> 2
               OR has_table_privilege('delivery_planner',to_regclass('delivery_exit.route_plan'),
                                      'INSERT,UPDATE,DELETE,TRUNCATE') THEN
                RAISE EXCEPTION 'Original planning mirror retired or incomplete; keep native PostgreSQL planning active and inspect its grants';
            END IF;
        END IF;
        ALTER TABLE delivery_bridge.control ADD COLUMN IF NOT EXISTS adoption text;
        IF EXISTS (SELECT FROM delivery_bridge.control
                   WHERE phase NOT IN ('postgres','postgres_exit') AND adoption IS NULL) THEN
            RAISE EXCEPTION 'Finish the existing handback with its original connector before upgrading';
        END IF;
    END IF;
END $$;

-- Effects and receipts outlive a worker lease and a route deletion.
CREATE TABLE IF NOT EXISTS delivery_bridge.receipts (
    command_id text COLLATE "C" PRIMARY KEY CHECK (octet_length(command_id) BETWEEN 1 AND 256),
    id text COLLATE "C" NOT NULL CHECK (octet_length(id) BETWEEN 1 AND 100),
    version integer NOT NULL CHECK (version > 0),
    UNIQUE (id, version)
);
CREATE TABLE IF NOT EXISTS delivery_bridge.effects (
    id text COLLATE "C" PRIMARY KEY,
    command_id text NOT NULL,
    version integer NOT NULL CHECK (version > 0)
);

-- Carry only the portable planning contract. Application-specific defaults,
-- checks and unique indexes remain on the planning authority.
CREATE TABLE IF NOT EXISTS delivery_exit.route_plan (
    id text COLLATE "C" PRIMARY KEY CHECK (octet_length(id) BETWEEN 1 AND 100),
    route text CHECK (octet_length(route) <= 16384),
    stops bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS delivery_exit.receipts (LIKE delivery_bridge.receipts INCLUDING ALL);
CREATE TABLE IF NOT EXISTS delivery_exit.effects (LIKE delivery_bridge.effects INCLUDING ALL);

-- Keep a caller's enclosing transaction durable after its command function
-- returns. Preserve stronger standby policies such as remote_apply.
CREATE OR REPLACE FUNCTION delivery_bridge.require_durable_commit() RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
BEGIN
    IF current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on' THEN
        RAISE EXCEPTION 'Durable transfer requires fsync=on and full_page_writes=on';
    END IF;
    IF current_setting('synchronous_commit')='off' THEN
        PERFORM set_config('synchronous_commit','on',true);
    END IF;
END $$;
REVOKE ALL ON FUNCTION delivery_bridge.require_durable_commit() FROM PUBLIC;

-- Both entry points serialize a command identity and the operation fence.
-- The primary and unique constraints independently enforce identity and sequence.
-- Callers can pass collated columns. Lookup, replay and lock keys use byte identity.
CREATE OR REPLACE FUNCTION delivery_bridge.mark(p_command text,p_id text)
RETURNS TABLE(command_id text,id text,version integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog SET row_security=off AS $$
DECLARE
    mode text;
    result delivery_bridge.receipts;
    state_schema text;
BEGIN
    PERFORM delivery_bridge.require_durable_commit();
    SELECT phase INTO STRICT mode FROM delivery_bridge.control WHERE singleton FOR SHARE;
    IF p_command IS NULL OR p_id IS NULL THEN RAISE EXCEPTION 'Missing command identity or delivery key'; END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(p_command COLLATE "C", 207));
    state_schema := CASE WHEN mode = 'postgres_exit' THEN 'delivery_exit' ELSE 'delivery_bridge' END;
    EXECUTE format('SELECT * FROM %I.receipts WHERE command_id=$1 COLLATE "C"',state_schema)
        INTO result USING p_command;
    IF result.command_id IS NOT NULL THEN
        IF result.id <> p_id COLLATE "C" THEN RAISE EXCEPTION 'Command identity conflicts with the original delivery'; END IF;
        RETURN QUERY SELECT result.command_id,result.id,result.version;
        RETURN;
    END IF;
    IF mode NOT IN ('postgres','postgres_exit') THEN
        RAISE EXCEPTION 'Delivery writer is fenced in PostgreSQL (phase %); retry the same command identity',mode;
    END IF;
    IF mode = 'postgres' THEN
        PERFORM 1 FROM public.route_plan p WHERE p.id=p_id COLLATE "C" FOR KEY SHARE;
    ELSE
        PERFORM 1 FROM delivery_exit.route_plan p WHERE p.id=p_id COLLATE "C" FOR KEY SHARE;
    END IF;
    IF NOT FOUND THEN RAISE EXCEPTION 'Unknown delivery key'; END IF;

    EXECUTE format('INSERT INTO %I.effects AS e VALUES ($1,$2,1)
        ON CONFLICT (id) DO UPDATE SET command_id=EXCLUDED.command_id,version=e.version+1
        RETURNING command_id,id,version', state_schema) INTO result USING p_id,p_command;
    EXECUTE format('INSERT INTO %I.receipts VALUES ($1,$2,$3)',state_schema)
        USING result.command_id,result.id,result.version;
    RETURN QUERY SELECT result.command_id,result.id,result.version;
END $$;

DROP FUNCTION IF EXISTS delivery_bridge.apply_event(text,text,integer);
CREATE OR REPLACE FUNCTION delivery_bridge.apply_event(p_adoption text,p_command text,p_id text,p_version integer)
RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog SET row_security=off AS $$
DECLARE
    mode text;
    expected_adoption text;
    previous delivery_bridge.receipts;
    latest integer;
BEGIN
    PERFORM delivery_bridge.require_durable_commit();
    SELECT phase,adoption INTO STRICT mode,expected_adoption FROM delivery_bridge.control WHERE singleton FOR SHARE;
    IF mode NOT IN ('adopting','flower','exiting') THEN
        RAISE EXCEPTION 'Recipient fenced (phase %)',mode;
    END IF;
    IF expected_adoption IS NULL OR p_adoption COLLATE "C" IS DISTINCT FROM expected_adoption THEN
        RAISE EXCEPTION 'Event belongs to a different delivery adoption';
    END IF;
    -- Preserve the previous writer's frozen ledger while it is being seeded.
    -- A claim racing the final enable response can be retried after adoption.
    IF mode='adopting' THEN RETURN 'deferred'; END IF;
    IF p_command IS NULL OR p_id IS NULL THEN RAISE EXCEPTION 'Missing command identity or delivery key'; END IF;
    PERFORM pg_advisory_xact_lock(hashtextextended(p_command COLLATE "C", 207));
    PERFORM pg_advisory_xact_lock(hashtextextended(p_id COLLATE "C", 208));
    SELECT * INTO previous FROM delivery_bridge.receipts WHERE command_id=p_command COLLATE "C";
    IF FOUND THEN
        IF previous.id IS DISTINCT FROM p_id COLLATE "C" OR previous.version IS DISTINCT FROM p_version THEN
            RAISE EXCEPTION 'Event identity conflicts with the original receipt';
        END IF;
        RETURN 'duplicate';
    END IF;
    SELECT version INTO latest FROM delivery_bridge.effects WHERE id=p_id COLLATE "C";
    IF p_version <= COALESCE(latest,0) THEN RAISE EXCEPTION 'Conflicting event at decided version'; END IF;
    IF p_version::bigint > COALESCE(latest,0)::bigint+1 THEN RETURN 'deferred'; END IF;
    INSERT INTO delivery_bridge.receipts VALUES (p_command,p_id,p_version);
    INSERT INTO delivery_bridge.effects VALUES (p_id,p_command,p_version)
        ON CONFLICT (id) DO UPDATE SET command_id=EXCLUDED.command_id,version=EXCLUDED.version;
    RETURN 'applied';
END $$;

-- Route planning stays at its original endpoint throughout the cutover. The
-- final transaction installs a fully reconciled independent PostgreSQL copy.
CREATE OR REPLACE FUNCTION delivery_bridge.mirror_plan() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog SET row_security=off AS $$
DECLARE
    mode text;
    affected text[];
BEGIN
    SELECT phase INTO STRICT mode FROM delivery_bridge.control WHERE singleton FOR SHARE;
    IF mode = 'postgres_exit' THEN
        IF TG_OP='TRUNCATE' THEN
            TRUNCATE delivery_exit.route_plan;
            -- An earlier AFTER TRUNCATE trigger may already have seeded new routes.
            INSERT INTO delivery_exit.route_plan SELECT id,route,stops FROM public.route_plan;
        ELSE
            -- Application triggers can make nested plan changes before this AFTER
            -- trigger runs. NEW and OLD identify the affected keys, while the
            -- current source rows carry their latest values and deletions.
            affected := CASE TG_OP WHEN 'INSERT' THEN ARRAY[NEW.id]
                                   WHEN 'DELETE' THEN ARRAY[OLD.id]
                                   ELSE ARRAY[OLD.id,NEW.id] END;
            MERGE INTO delivery_exit.route_plan e USING (
                SELECT keys.id,p.id IS NOT NULL AS present,p.route,p.stops
                FROM (SELECT DISTINCT k COLLATE "C" AS id FROM unnest(affected) AS key(k)) keys
                LEFT JOIN public.route_plan p ON p.id=keys.id
            ) s ON e.id=s.id
            WHEN MATCHED AND NOT s.present THEN DELETE
            WHEN MATCHED AND (e.route COLLATE "C",e.stops) IS DISTINCT FROM (s.route COLLATE "C",s.stops) THEN
                UPDATE SET route=s.route,stops=s.stops
            WHEN NOT MATCHED BY TARGET AND s.present THEN INSERT (id,route,stops) VALUES(s.id,s.route,s.stops);
        END IF;
    END IF;
    RETURN NULL;
END $$;
DO $$
BEGIN
    -- Avoid source DDL (and changing its replication epoch) when setup repeats.
    IF NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid='public.route_plan'::regclass
                   AND tgname='delivery_plan_mirror' AND tgtype=29 AND tgqual IS NULL
                   AND tgattr=''::int2vector AND tgnargs=0 AND tgconstraint=0
                   AND tgfoid='delivery_bridge.mirror_plan()'::regprocedure) THEN
        CREATE OR REPLACE TRIGGER delivery_plan_mirror AFTER INSERT OR UPDATE OR DELETE
            ON public.route_plan FOR EACH ROW EXECUTE FUNCTION delivery_bridge.mirror_plan();
    END IF;
    IF NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid='public.route_plan'::regclass
                   AND tgname='delivery_plan_truncate' AND tgtype=32 AND tgqual IS NULL
                   AND tgattr=''::int2vector AND tgnargs=0 AND tgconstraint=0
                   AND tgfoid='delivery_bridge.mirror_plan()'::regprocedure) THEN
        CREATE OR REPLACE TRIGGER delivery_plan_truncate AFTER TRUNCATE
            ON public.route_plan FOR EACH STATEMENT EXECUTE FUNCTION delivery_bridge.mirror_plan();
    END IF;
    IF EXISTS (SELECT FROM pg_trigger WHERE tgrelid='public.route_plan'::regclass
               AND tgname='delivery_plan_mirror' AND tgenabled<>'A') THEN
        ALTER TABLE public.route_plan ENABLE ALWAYS TRIGGER delivery_plan_mirror;
    END IF;
    IF EXISTS (SELECT FROM pg_trigger WHERE tgrelid='public.route_plan'::regclass
               AND tgname='delivery_plan_truncate' AND tgenabled<>'A') THEN
        ALTER TABLE public.route_plan ENABLE ALWAYS TRIGGER delivery_plan_truncate;
    END IF;
END $$;

REVOKE ALL ON FUNCTION delivery_bridge.mark(text,text),
    delivery_bridge.apply_event(text,text,text,integer),delivery_bridge.mirror_plan() FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO delivery_planner;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON public.route_plan TO delivery_planner;
GRANT USAGE ON SCHEMA delivery_bridge TO delivery_client,delivery_worker;
GRANT EXECUTE ON FUNCTION delivery_bridge.mark(text,text) TO delivery_client;
GRANT EXECUTE ON FUNCTION delivery_bridge.apply_event(text,text,text,integer) TO delivery_worker;
GRANT USAGE ON SCHEMA delivery_exit TO delivery_client;
GRANT SELECT ON ALL TABLES IN SCHEMA delivery_exit TO delivery_client;
