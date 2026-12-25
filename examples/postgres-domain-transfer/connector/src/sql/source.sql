SELECT current_database(), d.oid, to_regclass('public.route_plan')::oid,
               (pg_control_system()).system_identifier::text, pg_is_in_recovery(),
               CASE WHEN NOT pg_is_in_recovery() THEN
                   left(pg_walfile_name(pg_current_wal_insert_lsn()),8) END,
               current_setting('server_version_num')::int / 10000,
               current_setting('server_encoding'),
               current_setting('fsync')::boolean AND current_setting('full_page_writes')::boolean,
               (SELECT setting::int FROM pg_settings WHERE name='max_slot_wal_keep_size')
        FROM pg_database d WHERE d.datname=current_database()
