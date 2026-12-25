-- The reader validates all changes before calling this session-local function.
-- Keep their original order and require exactly one affected key each.
CREATE OR REPLACE FUNCTION pg_temp.apply_changes(entries jsonb) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog AS $$
DECLARE
    c jsonb;
    k text;
    cmd text;
    v integer;
BEGIN
    FOR c IN SELECT value->'change' FROM jsonb_array_elements(entries) LOOP
        k := c->>'id';
        IF c->>'op' IN ('move','put') THEN
            SELECT command_id,version INTO cmd,v FROM delivery_stage.receipts
            WHERE id=k ORDER BY version DESC LIMIT 1;
        END IF;
        IF c->>'op'='put' THEN
            INSERT INTO delivery_stage.plans VALUES(k,c->>'route',(c->>'stops')::bigint,cmd,COALESCE(v,0));
        ELSIF c->>'op'='delete' THEN
            DELETE FROM delivery_stage.plans WHERE id=k;
        ELSE
            UPDATE delivery_stage.plans SET id=k,
                route=CASE WHEN c?'route' THEN c->>'route' ELSE route END,
                stops=COALESCE((c->>'stops')::bigint,stops),
                command_id=CASE WHEN c?'old_id' THEN cmd ELSE command_id END,
                version=CASE WHEN c?'old_id' THEN COALESCE(v,0) ELSE version END
            WHERE id=COALESCE(c->>'old_id',k);
        END IF;
        IF NOT FOUND THEN RAISE EXCEPTION 'Change references a missing plan'; END IF;
    END LOOP;
END $$;
