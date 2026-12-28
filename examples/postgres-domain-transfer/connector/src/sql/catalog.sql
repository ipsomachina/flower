SELECT c.relkind='r' AND c.relpersistence='p' AND c.relreplident='d'
                       AND NOT (c.relrowsecurity OR c.relforcerowsecurity)
                       AND NOT EXISTS (SELECT FROM pg_inherits WHERE c.oid IN (inhparent,inhrelid))
                       AND NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid=c.oid
                                       AND contype='p' AND condeferrable),
                   (SELECT jsonb_agg(jsonb_build_array(a.attname,a.atttypid::int,a.atttypmod,
                              a.attnotnull,a.attgenerated,COALESCE(coll.collisdeterministic,true)
                              AND (a.attname<>'id' OR a.attcollation='pg_catalog."C"'::regcollation),
                              EXISTS (SELECT FROM pg_index i WHERE i.indrelid=c.oid AND i.indisprimary
                                      AND i.indnkeyatts=1 AND i.indkey[0]=a.attnum))
                              ORDER BY a.attnum)
                    FROM pg_attribute a LEFT JOIN pg_collation coll ON coll.oid=a.attcollation
                    WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped),
                   to_jsonb(ARRAY(SELECT pg_get_expr(conbin,conrelid) FROM pg_constraint
                         WHERE conrelid=c.oid AND contype='c' AND convalidated)),
                   w.epoch, w.relation_oid=c.oid AND w.supported_oid=delivery_bridge.supported_plan_publication(),
                   (SELECT count(*)=2 FROM pg_event_trigger e
                    WHERE (e.evtname,e.evtevent) IN (('flower_plan_ddl','ddl_command_end'),
                                                      ('flower_plan_drop','sql_drop'))
                      AND e.evtenabled='A' AND e.evttags IS NULL
                      AND e.evtfoid='delivery_bridge.note_plan_ddl()'::regprocedure)
            FROM pg_class c CROSS JOIN delivery_bridge.plan_schema_epoch w
            WHERE c.oid=to_regclass('public.route_plan') AND c.oid=$1 AND w.singleton
