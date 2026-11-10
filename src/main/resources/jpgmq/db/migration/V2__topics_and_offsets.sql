CREATE TABLE jpgmq.topics (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY CHECK (id > 0),
    name text COLLATE "C" NOT NULL UNIQUE
        CHECK (name ~ '^[A-Za-z0-9._-]{1,249}$' AND name NOT IN ('.', '..')),
    partition_count integer NOT NULL CHECK (partition_count > 0),
    compacted boolean NOT NULL,
    retention_millis bigint CHECK (retention_millis > 0),
    -- Referenced below to enforce partition bounds without a trigger.
    UNIQUE (id, partition_count)
);

CREATE TABLE jpgmq.partition_offsets (
    topic_id bigint NOT NULL,
    partition_id integer NOT NULL,
    partition_count integer NOT NULL,
    next_offset bigint NOT NULL DEFAULT 0 CHECK (next_offset >= 0),
    PRIMARY KEY (topic_id, partition_id),
    FOREIGN KEY (topic_id, partition_count) REFERENCES jpgmq.topics (id, partition_count),
    CHECK (partition_id >= 0 AND partition_id < partition_count)
);
