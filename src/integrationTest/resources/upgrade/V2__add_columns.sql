SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL lock_timeout = '2s';

-- Adding to a partitioned parent also adds to its existing and future leaves.
DO $$
DECLARE
    target_table regclass;
BEGIN
    FOR target_table IN SELECT oid FROM pg_class
        WHERE relnamespace='jpgmq'::regnamespace AND relkind IN ('r','p')
          AND NOT relispartition AND relname<>'flyway_schema_history'
    LOOP
        EXECUTE format('ALTER TABLE %s ADD COLUMN target bigint, ADD COLUMN g bigint, ADD COLUMN k bigint', target_table);
    END LOOP;
END
$$;
