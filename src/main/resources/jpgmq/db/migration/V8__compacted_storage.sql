CREATE TABLE jpgmq.compaction_frontiers (
    topic_id bigint NOT NULL,
    partition_id integer NOT NULL,
    next_offset bigint NOT NULL DEFAULT 0 CHECK (next_offset >= 0),
    PRIMARY KEY (topic_id, partition_id),
    FOREIGN KEY (topic_id, partition_id) REFERENCES jpgmq.partition_offsets (topic_id, partition_id)
);

-- One bounded job at a time per topic. A published identity survives until the next
-- claim, so a lost commit response can be resolved without applying an old delta.
CREATE TABLE jpgmq.compaction_state (
    topic_id bigint PRIMARY KEY REFERENCES jpgmq.topics (id),
    job_id bigint NOT NULL DEFAULT 0 CHECK (job_id >= 0),
    status text NOT NULL DEFAULT 'idle',
    window_id bigint,
    partition_id integer,
    start_offset bigint,
    end_offset bigint,
    target_offset bigint,
    source_records integer,
    source_bytes bigint,
    winner_count integer,
    UNIQUE (topic_id, job_id),
    FOREIGN KEY (topic_id, window_id) REFERENCES jpgmq.storage_windows (topic_id, window_id),
    FOREIGN KEY (topic_id, partition_id) REFERENCES jpgmq.compaction_frontiers (topic_id, partition_id),
    CHECK (
        (status = 'idle' AND job_id = 0 AND window_id IS NULL AND partition_id IS NULL
            AND start_offset IS NULL AND end_offset IS NULL AND target_offset IS NULL
            AND source_records IS NULL AND source_bytes IS NULL AND winner_count IS NULL) OR
        (status IN ('building', 'ready', 'published') AND job_id > 0 AND window_id IS NOT NULL
            AND partition_id IS NOT NULL AND start_offset IS NOT NULL AND start_offset >= 0
            AND end_offset IS NOT NULL AND end_offset > start_offset AND
            ((status = 'building' AND target_offset IS NULL AND source_records IS NULL
                AND source_bytes IS NULL AND winner_count IS NULL) OR
             (status IN ('ready', 'published') AND target_offset IS NOT NULL
                AND target_offset > start_offset AND target_offset <= end_offset
                AND source_records IS NOT NULL AND source_records BETWEEN 0 AND 1000
                AND source_bytes IS NOT NULL AND source_bytes >= 0
                AND winner_count IS NOT NULL AND winner_count BETWEEN 0 AND source_records)))
    )
);

CREATE TABLE jpgmq.compaction_candidates (
    topic_id bigint NOT NULL,
    job_id bigint NOT NULL,
    partition_id integer NOT NULL,
    record_offset bigint NOT NULL CHECK (record_offset >= 0 AND record_offset < 9223372036854775807),
    window_id bigint NOT NULL,
    PRIMARY KEY (topic_id, job_id, partition_id, record_offset),
    FOREIGN KEY (topic_id, job_id) REFERENCES jpgmq.compaction_state (topic_id, job_id),
    FOREIGN KEY (topic_id, partition_id) REFERENCES jpgmq.compaction_frontiers (topic_id, partition_id),
    FOREIGN KEY (topic_id, window_id) REFERENCES jpgmq.storage_windows (topic_id, window_id)
);

CREATE FUNCTION jpgmq.create_compacted_storage(target_id bigint) RETURNS void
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
END;
$$;

CREATE FUNCTION jpgmq.initialize_compacted_storage() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM jpgmq.create_compacted_storage(NEW.id);
    RETURN NEW;
END;
$$;
CREATE TRIGGER initialize_compacted_storage AFTER INSERT ON jpgmq.topics
FOR EACH ROW EXECUTE FUNCTION jpgmq.initialize_compacted_storage();

CREATE FUNCTION jpgmq.initialize_compaction_frontier() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF (SELECT compacted FROM jpgmq.topics WHERE id = NEW.topic_id) THEN
        INSERT INTO jpgmq.compaction_frontiers (topic_id, partition_id) VALUES (NEW.topic_id, NEW.partition_id);
        INSERT INTO jpgmq.compaction_state (topic_id) VALUES (NEW.topic_id) ON CONFLICT DO NOTHING;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER initialize_compaction_frontier AFTER INSERT ON jpgmq.partition_offsets
FOR EACH ROW EXECUTE FUNCTION jpgmq.initialize_compaction_frontier();

DO $$
DECLARE
    topic_id bigint;
BEGIN
    FOR topic_id IN SELECT id FROM jpgmq.topics WHERE compacted ORDER BY id LOOP
        PERFORM jpgmq.create_compacted_storage(topic_id);
    END LOOP;
END;
$$;
INSERT INTO jpgmq.compaction_frontiers (topic_id, partition_id)
SELECT p.topic_id, p.partition_id FROM jpgmq.partition_offsets p JOIN jpgmq.topics t ON t.id = p.topic_id WHERE t.compacted;
INSERT INTO jpgmq.compaction_state (topic_id) SELECT id FROM jpgmq.topics WHERE compacted;
