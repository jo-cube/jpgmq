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
