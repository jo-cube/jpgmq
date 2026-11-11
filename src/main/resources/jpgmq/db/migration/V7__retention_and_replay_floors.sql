CREATE TABLE jpgmq.replay_floors (
    topic_id bigint NOT NULL,
    partition_id integer NOT NULL,
    next_offset bigint NOT NULL DEFAULT 0 CHECK (next_offset >= 0),
    PRIMARY KEY (topic_id, partition_id),
    FOREIGN KEY (topic_id, partition_id) REFERENCES jpgmq.partition_offsets (topic_id, partition_id)
);

INSERT INTO jpgmq.replay_floors (topic_id, partition_id)
SELECT topic_id, partition_id FROM jpgmq.partition_offsets;

CREATE FUNCTION jpgmq.initialize_replay_floor() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO jpgmq.replay_floors (topic_id, partition_id) VALUES (NEW.topic_id, NEW.partition_id);
    RETURN NEW;
END;
$$;

CREATE TRIGGER initialize_replay_floor AFTER INSERT ON jpgmq.partition_offsets
FOR EACH ROW EXECUTE FUNCTION jpgmq.initialize_replay_floor();

ALTER TABLE jpgmq.storage_windows DROP CONSTRAINT storage_windows_lifecycle;
ALTER TABLE jpgmq.storage_windows ADD CONSTRAINT storage_windows_lifecycle CHECK (
    (state = 'prepared' AND activated_at IS NULL AND sealed_at IS NULL) OR
    (state = 'active' AND activated_at IS NOT NULL AND sealed_at IS NULL) OR
    (state IN ('sealed', 'reclaiming', 'reclaimed') AND activated_at IS NOT NULL AND sealed_at IS NOT NULL)
);

-- Keep completed window identities/boundaries for recovery and audit, but do not scan
-- them again when finding the oldest outstanding maintenance operation.
CREATE INDEX storage_windows_retention ON jpgmq.storage_windows (topic_id, window_id)
WHERE state IN ('sealed', 'reclaiming');
