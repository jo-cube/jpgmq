ALTER TABLE jpgmq.topics ADD COLUMN active_window bigint NOT NULL DEFAULT 0 CHECK (active_window >= 0);

CREATE TABLE jpgmq.storage_windows (
    topic_id bigint NOT NULL REFERENCES jpgmq.topics (id),
    window_id bigint NOT NULL CHECK (window_id >= 0),
    opened_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (topic_id, window_id)
);

CREATE FUNCTION jpgmq.create_topic_storage(target_id bigint) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    definition jpgmq.topics%ROWTYPE;
    parent_name text := 'topic_' || target_id;
BEGIN
    SELECT * INTO STRICT definition FROM jpgmq.topics WHERE id = target_id;
    EXECUTE format(
        'CREATE TABLE jpgmq.%I (
            window_id bigint NOT NULL CHECK (window_id >= 0),
            partition_id integer NOT NULL CHECK (partition_id >= 0 AND partition_id < %s),
            record_offset bigint NOT NULL CHECK (record_offset >= 0),
            key bytea %s,
            value bytea,
            headers bytea NOT NULL DEFAULT decode(''0100000000'', ''hex'')
                CHECK (octet_length(headers) >= 5 AND get_byte(headers, 0) = 1),
            appended_at timestamptz NOT NULL DEFAULT statement_timestamp(),
            PRIMARY KEY (partition_id, record_offset, window_id)
        ) PARTITION BY RANGE (window_id)',
        parent_name, definition.partition_count,
        CASE WHEN definition.compacted THEN 'NOT NULL' ELSE '' END
    );
    EXECUTE format('CREATE TABLE jpgmq.%I PARTITION OF jpgmq.%I FOR VALUES FROM (0) TO (1)',
        parent_name || '_w0', parent_name);
    INSERT INTO jpgmq.storage_windows (topic_id, window_id) VALUES (target_id, 0);
END;
$$;

CREATE FUNCTION jpgmq.initialize_topic_storage() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM jpgmq.create_topic_storage(NEW.id);
    RETURN NEW;
END;
$$;

CREATE TRIGGER initialize_topic_storage AFTER INSERT ON jpgmq.topics
FOR EACH ROW EXECUTE FUNCTION jpgmq.initialize_topic_storage();

DO $$
DECLARE
    topic_id bigint;
BEGIN
    FOR topic_id IN SELECT id FROM jpgmq.topics ORDER BY id LOOP
        PERFORM jpgmq.create_topic_storage(topic_id);
    END LOOP;
END;
$$;

-- Deferred because a topic's AFTER INSERT trigger creates its initial window.
ALTER TABLE jpgmq.topics ADD CONSTRAINT topics_active_window_fkey
    FOREIGN KEY (id, active_window) REFERENCES jpgmq.storage_windows (topic_id, window_id)
    DEFERRABLE INITIALLY DEFERRED;
