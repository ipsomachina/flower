WITH histories AS (
            SELECT id,max(version) AS last,count(*) AS n FROM delivery_stage.receipts GROUP BY id
        )
        SELECT CASE WHEN h.last<>h.n THEN 'Incomplete receipt history'
                    ELSE 'Plan decision differs from the last receipt' END
        FROM histories h FULL JOIN delivery_stage.plans p USING(id)
        LEFT JOIN delivery_stage.receipts r ON r.command_id=p.command_id
        WHERE h.last<>h.n OR (p.id IS NOT NULL AND (
            p.version<>COALESCE(h.last,0) OR
            (p.version>0 AND (r.id,r.version) IS DISTINCT FROM (p.id,p.version))))
        LIMIT 1
