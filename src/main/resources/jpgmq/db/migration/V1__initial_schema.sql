COMMENT ON SCHEMA jpgmq IS 'Managed by jpgmq';

CREATE TABLE jpgmq.topics (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY CHECK (id > 0),
    name text COLLATE "C" NOT NULL UNIQUE
        CHECK (name ~ '^[A-Za-z0-9._-]{1,249}$' AND name NOT IN ('.', '..')),
    partition_count integer NOT NULL CHECK (partition_count > 0),
    compacted boolean NOT NULL,
    retention_millis bigint CHECK (retention_millis > 0),
    compaction_lag_millis bigint NOT NULL DEFAULT 0 CHECK (compaction_lag_millis >= 0),
    tombstone_retention_millis bigint CHECK (tombstone_retention_millis > 0),
    CHECK ((compacted AND retention_millis IS NULL) OR
           (NOT compacted AND compaction_lag_millis = 0 AND tombstone_retention_millis IS NULL)),
    active_window bigint NOT NULL DEFAULT 0 CHECK (active_window >= 0),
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

CREATE TABLE jpgmq.storage_windows (
    topic_id bigint NOT NULL REFERENCES jpgmq.topics (id),
    window_id bigint NOT NULL CHECK (window_id >= 0),
    opened_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    state text NOT NULL DEFAULT 'active',
    activated_at timestamptz DEFAULT statement_timestamp(),
    sealed_at timestamptz,
    CONSTRAINT storage_windows_id_limit CHECK (window_id < 9223372036854775807),
    CONSTRAINT storage_windows_lifecycle CHECK (
        (state = 'prepared' AND activated_at IS NULL AND sealed_at IS NULL) OR
        (state = 'active' AND activated_at IS NOT NULL AND sealed_at IS NULL) OR
        (state IN ('sealed', 'reclaiming', 'reclaimed') AND activated_at IS NOT NULL AND sealed_at IS NOT NULL)
    ),
    PRIMARY KEY (topic_id, window_id)
);

-- Circular topic/window identity: topic creation's AFTER INSERT trigger supplies window 0.
ALTER TABLE jpgmq.topics ADD CONSTRAINT topics_active_window_fkey
    FOREIGN KEY (id, active_window) REFERENCES jpgmq.storage_windows (topic_id, window_id)
    DEFERRABLE INITIALLY DEFERRED;

CREATE UNIQUE INDEX storage_windows_one_active ON jpgmq.storage_windows (topic_id) WHERE state = 'active';

CREATE INDEX storage_windows_retention ON jpgmq.storage_windows (topic_id, window_id)
WHERE state IN ('sealed', 'reclaiming');

-- Exclusive committed ends at sealing; physical boundaries are not replay floors.
CREATE TABLE jpgmq.window_partition_ends (
    topic_id bigint NOT NULL,
    window_id bigint NOT NULL,
    partition_id integer NOT NULL,
    next_offset bigint NOT NULL CHECK (next_offset >= 0),
    PRIMARY KEY (topic_id, window_id, partition_id),
    FOREIGN KEY (topic_id, window_id) REFERENCES jpgmq.storage_windows (topic_id, window_id),
    FOREIGN KEY (topic_id, partition_id) REFERENCES jpgmq.partition_offsets (topic_id, partition_id)
);

-- Physical replay validity and deletion-history validity share a lock row, not semantics.
CREATE TABLE jpgmq.replay_floors (
    topic_id bigint NOT NULL,
    partition_id integer NOT NULL,
    next_offset bigint NOT NULL DEFAULT 0 CHECK (next_offset >= 0),
    deletion_offset bigint NOT NULL DEFAULT 0 CHECK (deletion_offset >= 0),
    PRIMARY KEY (topic_id, partition_id),
    FOREIGN KEY (topic_id, partition_id) REFERENCES jpgmq.partition_offsets (topic_id, partition_id)
);

CREATE TABLE jpgmq.consumer_groups (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY CHECK (id > 0),
    name text COLLATE "C" NOT NULL UNIQUE
        CHECK (name ~ '^[A-Za-z0-9._-]{1,249}$' AND name NOT IN ('.', '..')),
    topic_id bigint NOT NULL REFERENCES jpgmq.topics (id),
    initial_offset text NOT NULL DEFAULT 'LATEST' CHECK (initial_offset IN ('EARLIEST', 'LATEST')),
    lease_millis bigint NOT NULL CHECK (lease_millis BETWEEN 1 AND 86400000),
    UNIQUE (id, topic_id)
);

CREATE TABLE jpgmq.group_members (
    group_id bigint NOT NULL REFERENCES jpgmq.consumer_groups (id),
    member_id uuid NOT NULL DEFAULT gen_random_uuid(),
    lease_until timestamptz NOT NULL CHECK (isfinite(lease_until)),
    PRIMARY KEY (group_id, member_id)
);

CREATE TABLE jpgmq.group_assignments (
    group_id bigint NOT NULL,
    topic_id bigint NOT NULL,
    partition_id integer NOT NULL,
    member_id uuid,
    generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    -- NULL progress means this assignment has never initialized.
    next_offset bigint CHECK (next_offset >= 0),
    bootstrap_target bigint CHECK (bootstrap_target >= 0),
    bootstrap_complete boolean NOT NULL DEFAULT false,
    bootstrap_valid_until timestamptz,
    bootstrap_deletion_offset bigint,
    CONSTRAINT group_assignments_bootstrap CHECK (
        (bootstrap_target IS NULL AND NOT bootstrap_complete) OR
        (bootstrap_target IS NOT NULL AND next_offset IS NOT NULL AND
            ((NOT bootstrap_complete AND next_offset <= bootstrap_target) OR
             (bootstrap_complete AND next_offset >= bootstrap_target)))
    ),
    CONSTRAINT group_assignments_bootstrap_validity CHECK (
        bootstrap_valid_until IS NULL OR
        (bootstrap_target IS NOT NULL AND NOT bootstrap_complete AND isfinite(bootstrap_valid_until))
    ),
    CONSTRAINT group_assignments_bootstrap_deletion CHECK (
        bootstrap_deletion_offset IS NULL OR
        (bootstrap_target IS NOT NULL AND NOT bootstrap_complete AND bootstrap_deletion_offset BETWEEN 0 AND bootstrap_target)
    ),
    PRIMARY KEY (group_id, partition_id),
    FOREIGN KEY (group_id, topic_id) REFERENCES jpgmq.consumer_groups (id, topic_id),
    FOREIGN KEY (topic_id, partition_id) REFERENCES jpgmq.partition_offsets (topic_id, partition_id),
    FOREIGN KEY (group_id, member_id) REFERENCES jpgmq.group_members (group_id, member_id),
    CHECK (member_id IS NULL OR generation > 0)
);

-- Supports membership removal without scanning every logical partition.
CREATE INDEX group_assignments_member ON jpgmq.group_assignments (group_id, member_id)
WHERE member_id IS NOT NULL;

-- Disconnected unfinished rebuilds protect their prefix only until durable invalidation.
CREATE INDEX group_assignments_bootstrap ON jpgmq.group_assignments (topic_id, partition_id, bootstrap_target)
WHERE bootstrap_target IS NOT NULL AND NOT bootstrap_complete AND bootstrap_valid_until IS NOT NULL;

CREATE TABLE jpgmq.compaction_frontiers (
    topic_id bigint NOT NULL,
    partition_id integer NOT NULL,
    next_offset bigint NOT NULL DEFAULT 0 CHECK (next_offset >= 0),
    PRIMARY KEY (topic_id, partition_id),
    FOREIGN KEY (topic_id, partition_id) REFERENCES jpgmq.partition_offsets (topic_id, partition_id)
);

-- One bounded job per topic; published identity resolves retries after a lost commit reply.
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
                AND source_records IS NOT NULL AND source_records BETWEEN 0 AND 10000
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

CREATE TABLE jpgmq.maintenance_topics (
    topic_id bigint PRIMARY KEY REFERENCES jpgmq.topics(id),
    owner_id uuid,
    generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    lease_until timestamptz,
    next_run timestamptz NOT NULL DEFAULT statement_timestamp(),
    partition_cursor integer NOT NULL DEFAULT 0 CHECK (partition_cursor >= 0),
    failures integer NOT NULL DEFAULT 0 CHECK (failures >= 0),
    last_error text,
    CHECK ((owner_id IS NULL) = (lease_until IS NULL))
);

-- Preserve an existing transaction timer: PostgreSQL does not reschedule an active
-- nonzero transaction timeout. Settings are local to the caller's transaction.
CREATE FUNCTION jpgmq.bound_group_transaction(lease_millis bigint) RETURNS text
LANGUAGE sql VOLATILE AS $$
    SELECT CASE WHEN current_setting('transaction_timeout')::interval = interval '0'
        THEN set_config('transaction_timeout', lease_millis::text || 'ms', true)
        ELSE current_setting('transaction_timeout')
    END
$$;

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
    EXECUTE format('CREATE INDEX %I ON jpgmq.%I (partition_id, appended_at, record_offset) WHERE value IS NULL',
        'compacted_' || target_id || '_tombstones', 'compacted_' || target_id);
END;
$$;

CREATE FUNCTION jpgmq.initialize_topic_storage() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM jpgmq.create_topic_storage(NEW.id);
    RETURN NEW;
END;
$$;

CREATE FUNCTION jpgmq.initialize_compacted_storage() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM jpgmq.create_compacted_storage(NEW.id);
    RETURN NEW;
END;
$$;

CREATE FUNCTION jpgmq.initialize_replay_floor() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO jpgmq.replay_floors (topic_id, partition_id) VALUES (NEW.topic_id, NEW.partition_id);
    RETURN NEW;
END;
$$;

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

CREATE FUNCTION jpgmq.initialize_maintenance() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO jpgmq.maintenance_topics(topic_id) VALUES (NEW.id);
    RETURN NEW;
END;
$$;

CREATE TRIGGER initialize_topic_storage AFTER INSERT ON jpgmq.topics
FOR EACH ROW EXECUTE FUNCTION jpgmq.initialize_topic_storage();

CREATE TRIGGER initialize_compacted_storage AFTER INSERT ON jpgmq.topics
FOR EACH ROW EXECUTE FUNCTION jpgmq.initialize_compacted_storage();

CREATE TRIGGER initialize_replay_floor AFTER INSERT ON jpgmq.partition_offsets
FOR EACH ROW EXECUTE FUNCTION jpgmq.initialize_replay_floor();

CREATE TRIGGER initialize_compaction_frontier AFTER INSERT ON jpgmq.partition_offsets
FOR EACH ROW EXECUTE FUNCTION jpgmq.initialize_compaction_frontier();

CREATE TRIGGER initialize_maintenance AFTER INSERT ON jpgmq.topics
FOR EACH ROW EXECUTE FUNCTION jpgmq.initialize_maintenance();
