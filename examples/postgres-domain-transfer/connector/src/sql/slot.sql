SELECT datoid, plugin, active, invalidation_reason, confirmed_flush_lsn::text,
               pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint,
               wal_status, safe_wal_size, pg_current_wal_insert_lsn()::text
        FROM pg_replication_slots WHERE slot_name=$1
