WITH records AS (SELECT value FROM jsonb_array_elements($1)),
plans AS (
    INSERT INTO delivery_stage.plans
    SELECT r.id,r.route,r.stops,r.command_id,r.version FROM records,
        LATERAL jsonb_populate_record(NULL::delivery_stage.plans, value->'row') r
    WHERE value ? 'row' RETURNING 1
), receipts AS (
    INSERT INTO delivery_stage.receipts
    SELECT r.command_id,r.id,r.version FROM records,
        LATERAL jsonb_populate_record(NULL::delivery_stage.receipts, value->'receipt') r
    WHERE value ? 'receipt' RETURNING 1
)
SELECT (SELECT count(*) FROM plans) + (SELECT count(*) FROM receipts)
