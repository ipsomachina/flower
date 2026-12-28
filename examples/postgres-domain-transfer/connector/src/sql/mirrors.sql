SELECT count(*) FROM pg_trigger
            WHERE tgrelid='public.route_plan'::regclass AND tgenabled='A'
              AND tgqual IS NULL AND tgattr=''::int2vector AND tgnargs=0 AND tgconstraint=0
              AND tgfoid='delivery_bridge.mirror_plan()'::regprocedure
              AND (tgname,tgtype) IN (('delivery_plan_mirror',29),('delivery_plan_truncate',32))
