-- V1: Create jpgmq metadata tables
-- These tables store topic, consumer group, and coordination metadata.
-- Topic data tables are NOT managed by Flyway — they are created dynamically by TopicAdmin.

-- ─── pgmq_topics ────────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS pgmq_topics (
    topic_name      TEXT        PRIMARY KEY,
    partition_count  SMALLINT    NOT NULL DEFAULT 4,
    compacted       BOOL        NOT NULL DEFAULT false,
    retention_ms    BIGINT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT pgmq_topics_partition_count_check CHECK (partition_count >= 1 AND partition_count <= 256)
);

-- ─── pgmq_consumer_groups ───────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS pgmq_consumer_groups (
    group_id            TEXT        PRIMARY KEY,
    topic_name          TEXT        NOT NULL REFERENCES pgmq_topics(topic_name),
    initial_offset      TEXT        NOT NULL DEFAULT 'latest',
    rebalance_delay_ms  INT         NOT NULL DEFAULT 500,
    rebalance_epoch     INT         NOT NULL DEFAULT 0,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT pgmq_consumer_groups_initial_offset_check CHECK (initial_offset IN ('earliest', 'latest'))
);

-- ─── pgmq_group_members ─────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS pgmq_group_members (
    group_id        TEXT        NOT NULL REFERENCES pgmq_consumer_groups(group_id),
    member_id       TEXT        NOT NULL,
    status          TEXT        NOT NULL DEFAULT 'joining',
    rebalance_epoch INT         NOT NULL DEFAULT 0,
    heartbeat_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    joined_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (group_id, member_id),
    CONSTRAINT pgmq_group_members_status_check CHECK (status IN ('joining', 'stable', 'leaving'))
);

CREATE INDEX IF NOT EXISTS pgmq_group_members_heartbeat_idx
    ON pgmq_group_members (group_id, heartbeat_at);

-- ─── pgmq_partition_assignments ─────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS pgmq_partition_assignments (
    group_id        TEXT        NOT NULL REFERENCES pgmq_consumer_groups(group_id),
    topic_name      TEXT        NOT NULL,
    partition_num   SMALLINT    NOT NULL,
    member_id       TEXT        NOT NULL,
    epoch           INT         NOT NULL DEFAULT 0,
    PRIMARY KEY (group_id, topic_name, partition_num)
);

-- ─── pgmq_offsets ───────────────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS pgmq_offsets (
    group_id         TEXT        NOT NULL REFERENCES pgmq_consumer_groups(group_id),
    topic_name       TEXT        NOT NULL,
    partition_num    SMALLINT    NOT NULL,
    committed_offset BIGINT      NOT NULL DEFAULT -1,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (group_id, topic_name, partition_num)
);

-- ─── pgmq_inflight_offsets ──────────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS pgmq_inflight_offsets (
    topic_name      TEXT        NOT NULL,
    partition_num   SMALLINT    NOT NULL,
    "offset"        BIGINT      NOT NULL,
    producer_id     TEXT        NOT NULL,
    acquired_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (topic_name, partition_num, "offset")
);

CREATE INDEX IF NOT EXISTS pgmq_inflight_offsets_gc_idx
    ON pgmq_inflight_offsets (topic_name, partition_num, acquired_at);
