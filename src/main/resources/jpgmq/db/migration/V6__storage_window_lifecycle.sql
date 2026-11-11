ALTER TABLE jpgmq.storage_windows
    ADD COLUMN state text NOT NULL DEFAULT 'active',
    ADD COLUMN activated_at timestamptz,
    ADD COLUMN sealed_at timestamptz,
    ADD CONSTRAINT storage_windows_id_limit CHECK (window_id < 9223372036854775807);

UPDATE jpgmq.storage_windows SET activated_at = opened_at;
ALTER TABLE jpgmq.storage_windows
    ALTER COLUMN activated_at SET DEFAULT statement_timestamp(),
    ADD CONSTRAINT storage_windows_lifecycle CHECK (
        (state = 'prepared' AND activated_at IS NULL AND sealed_at IS NULL) OR
        (state = 'active' AND activated_at IS NOT NULL AND sealed_at IS NULL) OR
        (state = 'sealed' AND activated_at IS NOT NULL AND sealed_at IS NOT NULL)
    );

CREATE UNIQUE INDEX storage_windows_one_active ON jpgmq.storage_windows (topic_id) WHERE state = 'active';

-- Exclusive committed ends at sealing. The preceding window's ends are this window's
-- start boundaries (zero for window 0); neither boundary is a consumer replay floor.
CREATE TABLE jpgmq.window_partition_ends (
    topic_id bigint NOT NULL,
    window_id bigint NOT NULL,
    partition_id integer NOT NULL,
    next_offset bigint NOT NULL CHECK (next_offset >= 0),
    PRIMARY KEY (topic_id, window_id, partition_id),
    FOREIGN KEY (topic_id, window_id) REFERENCES jpgmq.storage_windows (topic_id, window_id),
    FOREIGN KEY (topic_id, partition_id) REFERENCES jpgmq.partition_offsets (topic_id, partition_id)
);
