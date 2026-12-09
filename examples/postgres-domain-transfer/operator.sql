-- Apply in the domain database with psql as the setup administrator.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='delivery_transfer_operator') THEN
        CREATE ROLE delivery_transfer_operator LOGIN REPLICATION;
    ELSIF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='delivery_transfer_operator'
                      AND rolcanlogin AND rolreplication AND NOT rolsuper) THEN
        RAISE EXCEPTION 'Expected a non-superuser delivery_transfer_operator login with REPLICATION';
    END IF;
END $$;
GRANT CONNECT, CREATE, TEMPORARY ON DATABASE :"DBNAME" TO delivery_transfer_operator;
GRANT USAGE ON SCHEMA public, delivery_bridge, delivery_exit TO delivery_transfer_operator;
GRANT SELECT, MAINTAIN ON public.route_plan TO delivery_transfer_operator;
GRANT SELECT ON delivery_bridge.plan_schema_epoch, delivery_bridge.receipts,
                delivery_bridge.effects TO delivery_transfer_operator;
GRANT SELECT, UPDATE ON delivery_bridge.control TO delivery_transfer_operator;
GRANT EXECUTE ON FUNCTION delivery_bridge.supported_plan_publication(),
    delivery_bridge.apply_event(text,text,text,integer), delivery_bridge.merge_exit_plans(),
    pg_catalog.pg_logical_emit_message(boolean,text,text,boolean) TO delivery_transfer_operator;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON delivery_exit.route_plan TO delivery_transfer_operator;
GRANT SELECT, INSERT, TRUNCATE ON delivery_exit.receipts, delivery_exit.effects TO delivery_transfer_operator;
