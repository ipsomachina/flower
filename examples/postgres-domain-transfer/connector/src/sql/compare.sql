WITH records AS (SELECT value FROM jsonb_array_elements($1)),
matched AS (
    INSERT INTO pg_temp.delivery_replay_keys
    SELECT false,p.id FROM records
    CROSS JOIN LATERAL jsonb_populate_record(NULL::delivery_stage.plans, value->'row') r
    JOIN delivery_stage.plans p ON p.id=r.id AND
        (p.route,p.stops,p.command_id,p.version) IS NOT DISTINCT FROM
        (r.route,r.stops,r.command_id,r.version)
    UNION ALL
    SELECT true,p.command_id FROM records
    CROSS JOIN LATERAL jsonb_populate_record(NULL::delivery_stage.receipts, value->'receipt') r
    JOIN delivery_stage.receipts p ON (p.command_id,p.id,p.version)=(r.command_id,r.id,r.version)
    ON CONFLICT DO NOTHING RETURNING 1
)
SELECT count(*) FROM matched
