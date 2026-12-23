COMMENT ON SCHEMA jpgmq IS 'Managed by jpgmq';

CREATE TABLE jpgmq.topics (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY CHECK (id > 0),
    name text COLLATE "C" NOT NULL UNIQUE
        CHECK (name ~ '^[A-Za-z0-9._-]{1,249}$' AND name NOT IN ('.', '..')),
    partitions integer NOT NULL CHECK (partitions > 0),
    retention_millis bigint NOT NULL CHECK (retention_millis > 0),
    partitioner text NOT NULL CHECK (partitioner IN ('MURMUR2', 'MURMUR3')),
    compression text NOT NULL CHECK (compression IN ('LZ4', 'OFF')),
    key_lookup boolean NOT NULL
);

CREATE TABLE jpgmq.heads (
    topic_id bigint NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    next_offset bigint NOT NULL DEFAULT 0 CHECK (next_offset >= 0),
    segment bigint NOT NULL DEFAULT 0 CHECK (segment >= 0),
    PRIMARY KEY (topic_id, partition_id)
) WITH (fillfactor = 50);
