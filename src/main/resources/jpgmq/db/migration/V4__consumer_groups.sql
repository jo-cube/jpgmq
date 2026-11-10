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
    PRIMARY KEY (group_id, partition_id),
    FOREIGN KEY (group_id, topic_id) REFERENCES jpgmq.consumer_groups (id, topic_id),
    FOREIGN KEY (topic_id, partition_id) REFERENCES jpgmq.partition_offsets (topic_id, partition_id),
    FOREIGN KEY (group_id, member_id) REFERENCES jpgmq.group_members (group_id, member_id),
    CHECK (member_id IS NULL OR generation > 0)
);

-- Supports member removal's FK checks without scanning every partition for each member.
CREATE INDEX group_assignments_member ON jpgmq.group_assignments (group_id, member_id)
    WHERE member_id IS NOT NULL;

-- A paused transaction must not pin ownership forever. Leave an existing timer untouched:
-- PostgreSQL does not reschedule an active transaction timer when its nonzero value changes.
CREATE FUNCTION jpgmq.bound_group_transaction(lease_millis bigint) RETURNS text
LANGUAGE sql VOLATILE AS $$
    SELECT CASE WHEN current_setting('transaction_timeout')::interval = interval '0'
        THEN set_config('transaction_timeout', lease_millis::text || 'ms', true)
        ELSE current_setting('transaction_timeout')
    END
$$;
