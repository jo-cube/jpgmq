COMMENT ON SCHEMA jpgmq IS 'Managed by jpgmq';

CREATE TABLE jpgmq.topics (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY CHECK (id > 0),
    name text COLLATE "C" NOT NULL UNIQUE
        CHECK (name ~ '^[A-Za-z0-9._-]{1,249}$' AND name NOT IN ('.', '..')),
    partitions integer NOT NULL CHECK (partitions > 0),
    retention_millis bigint NOT NULL CHECK (retention_millis > 0),
    cleanup_policy text NOT NULL CHECK (cleanup_policy IN ('DELETE', 'COMPACT', 'COMPACT_DELETE')),
    min_compaction_lag_millis bigint NOT NULL CHECK (min_compaction_lag_millis >= 0),
    max_compaction_lag_millis bigint NOT NULL CHECK (max_compaction_lag_millis > 0),
    min_cleanable_dirty_ratio double precision NOT NULL CHECK (min_cleanable_dirty_ratio BETWEEN 0 AND 1),
    delete_retention_millis bigint NOT NULL CHECK (delete_retention_millis >= 0),
    CHECK (min_compaction_lag_millis <= max_compaction_lag_millis),
    CHECK (cleanup_policy <> 'COMPACT_DELETE' OR min_compaction_lag_millis <= retention_millis),
    partitioner text NOT NULL CHECK (partitioner IN ('MURMUR2', 'MURMUR3')),
    compression text NOT NULL CHECK (compression IN ('LZ4', 'OFF')),
    key_lookup boolean NOT NULL,
    slots smallint NOT NULL CHECK (slots >= 3),
    max_message_bytes integer NOT NULL CHECK (max_message_bytes BETWEEN 1 AND 4194304),
    first_segment bigint NOT NULL DEFAULT 0 CHECK (first_segment >= 0),
    write_segment bigint NOT NULL DEFAULT 0 CHECK (write_segment BETWEEN first_segment AND first_segment + slots - 1),
    next_partition integer NOT NULL DEFAULT 0 CHECK (next_partition BETWEEN 0 AND partitions),
    opened_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    next_run timestamptz NOT NULL DEFAULT '-infinity',
    last_error text,
    failures integer NOT NULL DEFAULT 0,
    blocked_on text,
    blocked_since timestamptz,
    attempts integer NOT NULL DEFAULT 0
);

CREATE TABLE jpgmq.heads (
    topic_id bigint NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    next_offset bigint NOT NULL DEFAULT 0 CHECK (next_offset >= 0),
    segment bigint NOT NULL DEFAULT 0 CHECK (segment >= 0),
    segment_start bigint NOT NULL DEFAULT 0 CHECK (segment_start BETWEEN 0 AND next_offset),
    PRIMARY KEY (topic_id, partition_id)
) WITH (fillfactor = 50);

CREATE TABLE jpgmq.floors (
    topic_id bigint NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    compacted_to bigint NOT NULL DEFAULT 0 CHECK (compacted_to >= 0),
    forgotten_to bigint NOT NULL DEFAULT 0 CHECK (forgotten_to BETWEEN 0 AND compacted_to),
    expired_to bigint NOT NULL DEFAULT 0 CHECK (expired_to BETWEEN 0 AND compacted_to),
    live_keys bigint NOT NULL DEFAULT 0 CHECK (live_keys BETWEEN 0 AND compacted_to),
    PRIMARY KEY (topic_id, partition_id)
);

-- Run even if no head matched. An exception here aborts the implicit transaction too.
CREATE FUNCTION jpgmq.check_publish(actual bigint, expected integer) RETURNS boolean
LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'Publishing requires READ COMMITTED isolation';
    END IF;
    IF actual <> expected THEN
        RAISE EXCEPTION 'Incomplete publish, stored % of % rows', actual, expected;
    END IF;
    RETURN current_setting('synchronous_commit') = 'off';
END
$$;

CREATE FUNCTION jpgmq.utf8(data bytea) RETURNS text
IMMUTABLE STRICT PARALLEL SAFE LANGUAGE plpgsql AS $$
BEGIN
    RETURN convert_from(data, 'UTF8');
EXCEPTION WHEN character_not_in_repertoire OR untranslatable_character THEN
    RETURN NULL;
END
$$;

CREATE FUNCTION jpgmq.expand_messages(
    p integer, base bigint, stamp timestamptz, keys bytea[], vals bytea[], fields text[]
) RETURNS TABLE (
    partition integer, "offset" bigint, "time" timestamptz,
    key text, value text, key_bytes bytea, value_bytes bytea, headers json
) IMMUTABLE PARALLEL SAFE LANGUAGE sql AS $$
    SELECT p, base + r.n - 1, stamp,
           jpgmq.utf8(r.k), jpgmq.utf8(r.v), r.k, r.v, r.h::json
    FROM unnest(keys, vals, fields) WITH ORDINALITY r(k, v, h, n)
$$;

CREATE FUNCTION jpgmq.messages_for_key(topic_name text, wanted bytea, in_partition integer DEFAULT NULL)
RETURNS TABLE (
    partition integer, "offset" bigint, "time" timestamptz,
    key text, value text, key_bytes bytea, value_bytes bytea, headers json
) STABLE LANGUAGE plpgsql AS $$
DECLARE
    topic jpgmq.topics;
    candidates text;
BEGIN
    SELECT * INTO STRICT topic FROM jpgmq.topics WHERE name = topic_name;
    IF topic.key_lookup THEN
        -- Keep the candidate scan coverable by the primary key. Never trust a print alone.
        candidates := format('WITH hits AS MATERIALIZED (
            SELECT partition_id, last_offset, slot FROM jpgmq.log_%s
            WHERE ($2 IS NULL OR partition_id = $2) AND $3 = ANY(key_prints)
        ) SELECT l.* FROM hits JOIN jpgmq.log_%s l USING (partition_id, last_offset, slot)', topic.id, topic.id);
    ELSE
        candidates := format('SELECT * FROM jpgmq.log_%s WHERE ($2 IS NULL OR partition_id = $2)', topic.id);
    END IF;
    RETURN QUERY EXECUTE format('
        SELECT m.* FROM (%s) l
        CROSS JOIN LATERAL jpgmq.expand_messages(l.partition_id, l.base_offset, l.appended_at, l.keys, l.vals, l.headers) m
        WHERE m.key_bytes = $1', candidates)
    USING wanted, in_partition, ((crc32c(wanted) + 2147483648) % 4294967296 - 2147483648)::integer;
END
$$;

CREATE FUNCTION jpgmq.messages_for_key(topic_name text, wanted text, in_partition integer DEFAULT NULL)
RETURNS TABLE (
    partition integer, "offset" bigint, "time" timestamptz,
    key text, value text, key_bytes bytea, value_bytes bytea, headers json
) STABLE LANGUAGE sql AS $$
    SELECT * FROM jpgmq.messages_for_key(topic_name, convert_to(wanted, 'UTF8'), in_partition)
$$;

CREATE TABLE jpgmq.groups (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text COLLATE "C" NOT NULL UNIQUE
);

CREATE TABLE jpgmq.members (
    group_id bigint NOT NULL,
    member_id uuid NOT NULL,
    topic_id bigint NOT NULL,
    lease_until timestamptz NOT NULL,
    rebalance boolean NOT NULL DEFAULT false,
    PRIMARY KEY (group_id, member_id)
) WITH (fillfactor = 70);

CREATE TABLE jpgmq.assignments (
    group_id bigint NOT NULL,
    topic_id bigint NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    member_id uuid,
    generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    position bigint NOT NULL CHECK (position >= 0),
    PRIMARY KEY (group_id, topic_id, partition_id)
) WITH (fillfactor = 60);

CREATE VIEW jpgmq.consumer_lag AS
SELECT g.name AS group_id, t.name AS topic, a.partition_id AS partition, a.member_id,
       a.position, h.next_offset AS head, h.next_offset - a.position AS distance, m.lease_until
FROM jpgmq.assignments a
JOIN jpgmq.groups g ON g.id = a.group_id
JOIN jpgmq.topics t ON t.id = a.topic_id
JOIN jpgmq.heads h USING (topic_id, partition_id)
LEFT JOIN jpgmq.members m USING (group_id, member_id);

CREATE TABLE jpgmq.segments (
    topic_id bigint NOT NULL,
    number bigint NOT NULL,
    closed_at timestamptz,
    PRIMARY KEY (topic_id, number)
);

-- The candidate scan is a hint. Recompute every transition after locking the
-- topic, in fresh snapshots of this volatile function.
CREATE FUNCTION jpgmq.maintain(after_id bigint) RETURNS bigint LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    t jpgmq.topics;
    oldest timestamptz;
    leaf text;
    p integer;
    reason text;
    retry boolean := false;
    previous_timeout text;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' OR pg_is_in_recovery() THEN
        RAISE EXCEPTION 'Maintenance requires READ COMMITTED on the primary';
    END IF;
    SELECT * INTO t FROM jpgmq.topics x
    WHERE x.cleanup_policy = 'DELETE' AND x.next_run <= statement_timestamp() AND (
        x.last_error IS NOT NULL OR
        EXISTS (SELECT FROM jpgmq.segments s WHERE s.topic_id=x.id AND
            (s.closed_at IS NULL OR (s.number=x.first_segment AND
                extract(epoch FROM statement_timestamp()-s.closed_at)*1000 >= x.retention_millis))) OR
        (x.write_segment-x.first_segment < x.slots-1 AND
            extract(epoch FROM statement_timestamp()-x.opened_at)*1000*(x.slots-2) >= x.retention_millis AND
            EXISTS (SELECT FROM jpgmq.heads h WHERE h.topic_id=x.id AND h.next_offset>h.segment_start))
    )
    ORDER BY x.id <= after_id, x.id LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN NULL; END IF;

    BEGIN
        SELECT closed_at INTO oldest FROM jpgmq.segments WHERE topic_id=t.id AND number=t.first_segment;
        IF extract(epoch FROM clock_timestamp()-oldest)*1000 >= t.retention_millis THEN
            leaf := format('jpgmq.log_%s_%s', t.id, t.first_segment % t.slots);
            previous_timeout := current_setting('lock_timeout');
            BEGIN
                PERFORM set_config('lock_timeout', '50ms', true);
                EXECUTE 'LOCK TABLE ' || leaf || ' IN ACCESS EXCLUSIVE MODE' ||
                    CASE WHEN t.attempts < 10 THEN ' NOWAIT' ELSE '' END;
                EXECUTE 'TRUNCATE TABLE ' || leaf;
                DELETE FROM jpgmq.segments WHERE topic_id=t.id AND number=t.first_segment;
                UPDATE jpgmq.topics SET first_segment=first_segment+1 WHERE id=t.id;
            EXCEPTION WHEN lock_not_available THEN
                reason := leaf;
                retry := true;
            END;
            PERFORM set_config('lock_timeout', previous_timeout, true);
        ELSIF EXISTS (SELECT FROM jpgmq.segments WHERE topic_id=t.id AND number=t.write_segment-1 AND closed_at IS NULL) THEN
            -- One page of fixed-width head fields per pass on a standard build.
            -- Seek through the PK. The cursor is a hint, never proof of closure.
            WITH ready AS MATERIALIZED (
                SELECT partition_id FROM jpgmq.heads
                WHERE topic_id=t.id AND partition_id>=t.next_partition AND segment<t.write_segment
                ORDER BY partition_id LIMIT 256 FOR NO KEY UPDATE SKIP LOCKED
            ), moved AS (
                UPDATE jpgmq.heads h SET segment=t.write_segment, segment_start=h.next_offset
                FROM ready r WHERE h.topic_id=t.id AND h.partition_id=r.partition_id
                RETURNING h.partition_id
            )
            SELECT max(partition_id) INTO p FROM moved;
            IF p IS NOT NULL THEN
                UPDATE jpgmq.topics SET next_partition=p+1 WHERE id=t.id;
            ELSE
                IF t.next_partition<>0 THEN
                    UPDATE jpgmq.topics SET next_partition=0 WHERE id=t.id;
                END IF;
                -- A skipped head may still be accepting writes into the old segment.
                SELECT partition_id INTO p FROM jpgmq.heads
                WHERE topic_id=t.id AND segment<=t.write_segment-1 ORDER BY partition_id LIMIT 1;
                IF FOUND THEN
                    reason := 'partition ' || p;
                    retry := true;
                ELSE
                    UPDATE jpgmq.segments SET closed_at=clock_timestamp()
                    WHERE topic_id=t.id AND number=t.write_segment-1;
                    IF t.write_segment-t.first_segment = t.slots-1 THEN
                        reason := 'retention of segment ' || t.first_segment;
                    END IF;
                END IF;
            END IF;
        ELSIF t.write_segment-t.first_segment < t.slots-1 AND
                extract(epoch FROM clock_timestamp()-t.opened_at)*1000*(t.slots-2) >= t.retention_millis AND
                EXISTS (SELECT FROM jpgmq.heads WHERE topic_id=t.id AND next_offset>segment_start) AND
                NOT EXISTS (SELECT FROM jpgmq.heads WHERE topic_id=t.id AND segment<t.write_segment) THEN
            INSERT INTO jpgmq.segments(topic_id, number) VALUES (t.id,t.write_segment);
            UPDATE jpgmq.topics SET write_segment=write_segment+1, opened_at=clock_timestamp() WHERE id=t.id;
        END IF;

        IF reason IS NOT NULL OR t.blocked_on IS NOT NULL OR t.last_error IS NOT NULL THEN
            UPDATE jpgmq.topics SET last_error=NULL, failures=0, blocked_on=reason,
                blocked_since=CASE WHEN reason IS NULL THEN NULL WHEN reason=t.blocked_on THEN t.blocked_since
                    ELSE clock_timestamp() END,
                attempts=CASE WHEN retry AND reason=t.blocked_on THEN least(t.attempts+1,1000)
                              WHEN retry THEN 1 ELSE 0 END,
                next_run=CASE WHEN retry THEN clock_timestamp()+interval '100 milliseconds' ELSE '-infinity' END
            WHERE id=t.id;
        END IF;
    EXCEPTION WHEN OTHERS THEN
        UPDATE jpgmq.topics SET last_error=SQLSTATE || ' ' || SQLERRM, failures=least(t.failures+1,10),
            next_run=clock_timestamp()+interval '1 second' * (1 << least(8,t.failures))
        WHERE id=t.id;
    END;
    RETURN t.id;
END
$$;
