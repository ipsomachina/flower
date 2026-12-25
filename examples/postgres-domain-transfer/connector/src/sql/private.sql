SELECT name,
        c.relkind='r' AND c.relpersistence='p' AND NOT EXISTS
            (SELECT FROM pg_inherits h WHERE c.oid IN (h.inhrelid,h.inhparent)),
        NOT (c.relrowsecurity OR c.relforcerowsecurity)
          AND NOT EXISTS (SELECT FROM pg_rewrite r WHERE r.ev_class=c.oid)
          AND NOT EXISTS (SELECT FROM pg_trigger t WHERE t.tgrelid=c.oid),
        to_jsonb(ARRAY(SELECT a.attname || ':' || format_type(a.atttypid,a.atttypmod) ||
                     CASE WHEN a.attnotnull THEN '!' ELSE '' END ||
                     CASE WHEN a.attgenerated<>'' OR a.attidentity<>'' OR NOT col.collisdeterministic
                              THEN '/unsupported'
                          WHEN a.attname='id' OR (c.relname='receipts' AND a.attname='command_id')
                              THEN CASE WHEN a.attcollation='pg_catalog."C"'::regcollation
                                        THEN '/C' ELSE '/unsupported' END
                          ELSE '' END
              FROM pg_attribute a LEFT JOIN pg_collation col ON col.oid=a.attcollation
              WHERE a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped ORDER BY a.attnum)),
        to_jsonb(ARRAY(SELECT CASE WHEN i.indimmediate AND i.indisvalid AND i.indisready AND i.indislive
                               AND i.indpred IS NULL AND i.indexprs IS NULL AND am.amname='btree'
                     THEN (SELECT string_agg(a.attname,',' ORDER BY k.n)
                           FROM unnest(i.indkey,i.indcollation,i.indclass) WITH ORDINALITY
                               k(attnum,coll_oid,class_oid,n)
                           JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=k.attnum
                           JOIN pg_opclass op ON op.oid=k.class_oid
                           WHERE k.n<=i.indnkeyatts
                           HAVING bool_and(op.opcdefault AND a.attcollation=k.coll_oid)) END
              FROM pg_index i JOIN pg_class idx ON idx.oid=i.indexrelid JOIN pg_am am ON am.oid=idx.relam
              WHERE i.indrelid=c.oid AND i.indisunique))
        FROM jsonb_array_elements_text($1::jsonb) required(name) LEFT JOIN pg_class c ON c.oid=to_regclass(name)
        ORDER BY name
