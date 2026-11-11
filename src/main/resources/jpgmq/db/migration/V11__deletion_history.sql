-- Physical replay validity and deletion-history validity share a lock row, not semantics.
ALTER TABLE jpgmq.replay_floors ADD COLUMN deletion_offset bigint NOT NULL DEFAULT 0 CHECK (deletion_offset >= 0);
ALTER TABLE jpgmq.group_assignments
    ADD COLUMN bootstrap_deletion_offset bigint,
    ADD CONSTRAINT group_assignments_bootstrap_deletion CHECK (
        bootstrap_deletion_offset IS NULL OR
        (bootstrap_target IS NOT NULL AND NOT bootstrap_complete AND bootstrap_deletion_offset BETWEEN 0 AND bootstrap_target)
    );
UPDATE jpgmq.group_assignments SET bootstrap_deletion_offset=0
WHERE bootstrap_target IS NOT NULL AND NOT bootstrap_complete;

CREATE OR REPLACE FUNCTION jpgmq.create_compacted_storage(target_id bigint) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    definition jpgmq.topics%ROWTYPE;
BEGIN
    SELECT * INTO STRICT definition FROM jpgmq.topics WHERE id = target_id;
    IF NOT definition.compacted THEN RETURN; END IF;
    EXECUTE format(
        'CREATE TABLE jpgmq.%I (
            partition_id integer NOT NULL CHECK (partition_id >= 0 AND partition_id < %s),
            record_offset bigint NOT NULL CHECK (record_offset >= 0 AND record_offset < 9223372036854775807),
            key bytea NOT NULL,
            key_hash bytea GENERATED ALWAYS AS (sha256(key)) STORED,
            value bytea,
            headers bytea NOT NULL CHECK (octet_length(headers) >= 5 AND get_byte(headers, 0) = 1),
            appended_at timestamptz NOT NULL,
            PRIMARY KEY (partition_id, record_offset)
        )', 'compacted_' || target_id, definition.partition_count);
    EXECUTE format('CREATE INDEX ON jpgmq.%I (partition_id, key_hash)', 'compacted_' || target_id);
    EXECUTE format('CREATE INDEX %I ON jpgmq.%I (partition_id, appended_at, record_offset) WHERE value IS NULL',
        'compacted_' || target_id || '_tombstones', 'compacted_' || target_id);
END;
$$;

DO $$
DECLARE
    target_id bigint;
BEGIN
    FOR target_id IN SELECT id FROM jpgmq.topics WHERE compacted ORDER BY id LOOP
        EXECUTE format('CREATE INDEX %I ON jpgmq.%I (partition_id, appended_at, record_offset) WHERE value IS NULL',
            'compacted_' || target_id || '_tombstones', 'compacted_' || target_id);
    END LOOP;
END;
$$;
