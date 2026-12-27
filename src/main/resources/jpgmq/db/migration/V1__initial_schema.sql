COMMENT ON SCHEMA jpgmq IS 'Managed by jpgmq';
SET LOCAL search_path = pg_catalog, pg_temp;

-- Expiry, failed scans and folds whose floor was locked. A null part means the scan itself.
CREATE TYPE jpgmq.cleanup_retry AS (stage integer, part integer, due timestamptz, attempts integer, message text);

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
    next_phase integer NOT NULL DEFAULT 0,
    fold_partition integer NOT NULL DEFAULT 0,
    marker_partition integer NOT NULL DEFAULT 0,
    age_partition integer NOT NULL DEFAULT 0,
    expiry_limit integer NOT NULL DEFAULT 1000 CHECK (expiry_limit BETWEEN 1 AND 10000),
    idle_minutes integer NOT NULL DEFAULT 1 CHECK (idle_minutes BETWEEN 1 AND 60),
    pass_limit integer NOT NULL DEFAULT 1000 CHECK (pass_limit BETWEEN 1 AND 100000),
    seen_waiting numeric,
    rest_factor numeric NOT NULL DEFAULT 10,
    last_fold timestamptz,
    idle_leaf regclass,
    idle_inserts bigint,
    opened_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    next_run timestamptz NOT NULL DEFAULT '-infinity',
    last_attempt timestamptz,
    error_since timestamptz,
    expiry_due timestamptz,
    retries jpgmq.cleanup_retry[],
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
    first_append timestamptz,
    segment_start bigint NOT NULL DEFAULT 0 CHECK (segment_start BETWEEN 0 AND next_offset),
    PRIMARY KEY (topic_id, partition_id)
) WITH (fillfactor = 50);

CREATE TABLE jpgmq.floors (
    topic_id bigint NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    compacted_to bigint NOT NULL DEFAULT 0 CHECK (compacted_to >= 0),
    forgotten_to bigint NOT NULL DEFAULT 0 CHECK (forgotten_to BETWEEN 0 AND compacted_to),
    expired_to bigint NOT NULL DEFAULT 0 CHECK (expired_to BETWEEN 0 AND compacted_to),
    waiting_since timestamptz,
    fold_retry_at timestamptz,
    fold_error text,
    fold_failures integer NOT NULL DEFAULT 0,
    marker_seen_to bigint NOT NULL DEFAULT 0 CHECK (marker_seen_to BETWEEN 0 AND compacted_to),
    marker_seen_at timestamptz,
    live_keys bigint NOT NULL DEFAULT 0 CHECK (live_keys BETWEEN 0 AND compacted_to),
    PRIMARY KEY (topic_id, partition_id)
);

-- Run even if no head matched. An exception here aborts the implicit transaction too.
CREATE FUNCTION jpgmq.check_publish(actual bigint, expected integer) RETURNS boolean
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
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
IMMUTABLE STRICT PARALLEL SAFE LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    RETURN convert_from(data, 'UTF8');
EXCEPTION WHEN character_not_in_repertoire OR untranslatable_character THEN
    RETURN NULL;
END
$$;

-- What every view and lookup returns for one message.
CREATE TYPE jpgmq.message AS (
    partition integer, "offset" bigint, "time" timestamptz,
    key text, value text, key_bytes bytea, value_bytes bytea, headers json
);

CREATE FUNCTION jpgmq.expand_messages(
    p integer, base bigint, stamp timestamptz, keys bytea[], vals bytea[], fields text[]
) RETURNS SETOF jpgmq.message IMMUTABLE PARALLEL SAFE LANGUAGE sql
BEGIN ATOMIC
    SELECT p, base + r.n - 1, stamp,
           jpgmq.utf8(r.k), jpgmq.utf8(r.v), r.k, r.v, r.h::json
    FROM unnest(keys, vals, fields) WITH ORDINALITY r(k, v, h, n);
END;

-- Every lookup starts here. A mistake is an error, so an empty answer
-- always means that no such message is stored.
--
-- TRUNCATE ignores snapshots. A lookup whose snapshot is older than a fold
-- would miss the folded message in latest, and in the log too once its
-- table was emptied. So the lookups are VOLATILE and read the floors, the
-- latest values and the log in one statement. PostgreSQL then takes a new
-- snapshot after it has locked all of them. The stricter isolation levels
-- keep their old snapshot.
CREATE FUNCTION jpgmq.find_topic(topic_name text, parts integer[], expected_id bigint DEFAULT NULL) RETURNS jpgmq.topics
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    topic jpgmq.topics;
    unknown integer;
BEGIN
    SELECT * INTO topic FROM jpgmq.topics WHERE name = topic_name;
    IF NOT FOUND THEN
        RAISE undefined_object USING MESSAGE = format('Topic %L not found', topic_name);
    END IF;
    IF topic.id <> expected_id THEN
        RAISE undefined_object USING MESSAGE =
            format('Topic %L was deleted and created again. Open it again.', topic_name);
    END IF;
    SELECT p INTO unknown FROM unnest(parts) p WHERE p NOT BETWEEN 0 AND topic.partitions - 1 LIMIT 1;
    IF FOUND THEN
        RAISE invalid_parameter_value USING MESSAGE =
            format('Topic %L has partitions 0 to %s, not %s', topic_name, topic.partitions - 1, unknown);
    END IF;
    IF topic.cleanup_policy <> 'DELETE' AND
        current_setting('transaction_isolation') IN ('repeatable read', 'serializable') THEN
        RAISE feature_not_supported USING
            MESSAGE = 'Looking inside a compacted topic requires READ COMMITTED isolation',
            HINT = 'A table emptied after an older snapshot would hide stored messages.';
    END IF;
    RETURN topic;
END
$$;

-- Both lookups by key. Walk each partition from its end. With key lookup
-- the walk stays in the primary key and opens only rows with a matching
-- print. Never trust a print alone. The planner would rather read whole
-- tables, because it does not know that rows lie in the order of offsets.
CREATE FUNCTION jpgmq.find_key(topic_name text, wanted bytea, in_partition integer, per_partition integer)
RETURNS SETOF jpgmq.message LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp
SET jit = off SET enable_seqscan = off SET enable_bitmapscan = off AS $$
DECLARE
    topic jpgmq.topics := jpgmq.find_topic(topic_name, ARRAY[in_partition]);
    kept text := 'WHERE partition_id=h.partition_id AND last_offset>=coalesce(f.compacted_to,0)';
    rows text := format('(SELECT * FROM jpgmq.log_%s %s) l', topic.id, kept);
    retained text := '';
BEGIN
    IF wanted IS NULL THEN
        RAISE null_value_not_allowed USING MESSAGE = 'Give a key. A message without one has nothing to look up';
    END IF;
    IF topic.key_lookup THEN
        rows := format('(
            SELECT last_offset, slot FROM jpgmq.log_%1$s %2$s AND $4=ANY(key_prints)
        ) hit JOIN jpgmq.log_%1$s l
            ON l.partition_id=h.partition_id AND l.last_offset=hit.last_offset AND l.slot=hit.slot', topic.id, kept);
    END IF;
    IF topic.cleanup_policy <> 'DELETE' THEN
        retained := format('UNION ALL
            SELECT v.partition_id, v.record_offset, v.appended_at,
                   jpgmq.utf8(v.key), jpgmq.utf8(v.value), v.key, v.value, v.headers::json
            FROM jpgmq.latest_%s v
            WHERE v.partition_id=h.partition_id AND v.key_hash=substr(sha256($1),1,16)
              AND v.key=$1 AND v.record_offset<f.compacted_to', topic.id);
    END IF;
    RETURN QUERY EXECUTE format('
        SELECT found.* FROM jpgmq.heads h LEFT JOIN jpgmq.floors f USING (topic_id,partition_id)
        CROSS JOIN LATERAL (
            SELECT * FROM ((
                SELECT m.* FROM %2$s
                CROSS JOIN LATERAL jpgmq.expand_messages(l.partition_id,l.base_offset,l.appended_at,l.keys,l.vals,l.headers) m
                WHERE m.key_bytes=$1 ORDER BY l.last_offset DESC, m."offset" DESC LIMIT $3
            ) %3$s) hits ORDER BY "offset" DESC LIMIT $3
        ) found
        WHERE h.topic_id=%1$s AND ($2 IS NULL OR h.partition_id=$2)
        ORDER BY partition, "offset"',
        topic.id, rows, retained)
    USING wanted, in_partition, per_partition, ((crc32c(wanted) + 2147483648) % 4294967296 - 2147483648)::integer;
END
$$;

CREATE FUNCTION jpgmq.messages_for_key(topic_name text, wanted bytea, in_partition integer DEFAULT NULL)
RETURNS SETOF jpgmq.message LANGUAGE sql
BEGIN ATOMIC
    SELECT * FROM jpgmq.find_key(topic_name, wanted, in_partition, NULL);
END;

CREATE FUNCTION jpgmq.messages_for_key(topic_name text, wanted text, in_partition integer DEFAULT NULL)
RETURNS SETOF jpgmq.message LANGUAGE sql
BEGIN ATOMIC
    SELECT * FROM jpgmq.find_key(topic_name, convert_to(wanted, 'UTF8'), in_partition, NULL);
END;

CREATE FUNCTION jpgmq.latest_value(topic_name text, wanted bytea)
RETURNS SETOF jpgmq.message LANGUAGE sql
BEGIN ATOMIC
    SELECT * FROM jpgmq.find_key(topic_name, wanted, NULL, 1);
END;

CREATE FUNCTION jpgmq.latest_value(topic_name text, wanted text)
RETURNS SETOF jpgmq.message LANGUAGE sql
BEGIN ATOMIC
    SELECT * FROM jpgmq.find_key(topic_name, convert_to(wanted, 'UTF8'), NULL, 1);
END;

-- The one reader behind the lookups by offset, age and time. It reads
-- forwards from a start per partition, or backwards from the heads if there
-- are no starts. Rows are chosen by their narrow columns first and
-- only the messages returned are unpacked. Offsets have no gaps from the
-- floor on, so the range on last_offset bounds the rows read there.
-- A row holds at most 500 messages.
CREATE FUNCTION jpgmq.read_messages(topic jpgmq.topics, parts integer[], starts bigint[], amount integer, by_time boolean)
RETURNS SETOF jpgmq.message LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET jit = off AS $$
DECLARE
    backwards boolean := starts IS NULL;
    direction text := CASE WHEN backwards THEN 'DESC' ELSE 'ASC' END;
    ordering text := format(CASE WHEN by_time THEN '"time" %1$s, ' ELSE '' END || 'partition, "offset" %1$s', direction);
    retained text := '';
    contents text := '';
BEGIN
    IF amount IS NULL OR amount < 0 THEN
        RAISE invalid_parameter_value USING MESSAGE = 'Give the number of messages, zero or more';
    END IF;
    IF topic.cleanup_policy <> 'DELETE' THEN
        retained := format('UNION ALL (
            SELECT -1, record_offset, record_offset, appended_at FROM jpgmq.latest_%s
            WHERE partition_id=b.p AND record_offset>=b.low AND record_offset<b.floor
            ORDER BY record_offset %s LIMIT $3)', topic.id, direction);
        contents := format('UNION ALL
            SELECT v.partition_id, v.record_offset, v.appended_at,
                   jpgmq.utf8(v.key), jpgmq.utf8(v.value), v.key, v.value, v.headers::json
            FROM picked k CROSS JOIN LATERAL (
                SELECT * FROM jpgmq.latest_%s
                WHERE k.slot=-1 AND partition_id=k.partition AND record_offset=k."offset" LIMIT 1
            ) v', topic.id);
    END IF;
    RETURN QUERY EXECUTE format('
        WITH bounds AS (
            SELECT h.partition_id AS p, f.compacted_to AS floor,
                   CASE WHEN $4 THEN 0 ELSE least(w.start,h.next_offset) END AS low,
                   greatest(f.compacted_to,CASE WHEN $4 THEN h.next_offset-$3 ELSE least(w.start,h.next_offset) END) AS dense
            FROM unnest($1,$2) w(p,start)
            JOIN jpgmq.heads h ON h.topic_id=%1$s AND h.partition_id=w.p
            LEFT JOIN jpgmq.floors f ON f.topic_id=%1$s AND f.partition_id=w.p
        ), entries AS (
            SELECT b.p AS partition, r.slot, greatest(r.first,b.low) AS first, r.last AS "offset", r.stamp AS "time"
            FROM bounds b CROSS JOIN LATERAL ((
                SELECT slot::integer AS slot, base_offset AS first, last_offset AS last, appended_at AS stamp
                FROM jpgmq.log_%1$s
                WHERE partition_id=b.p AND last_offset>=b.dense AND last_offset<b.dense+$3+500
                ORDER BY last_offset %2$s LIMIT $3) %3$s
            ) r
        ), sized AS (
            SELECT *, sum("offset"-first+1) OVER (ORDER BY %5$s ROWS UNBOUNDED PRECEDING)::bigint AS total
            FROM entries
        ), picked AS (
            SELECT partition, slot, "offset",
                   CASE WHEN $4 THEN first+greatest(0,total-$3) ELSE first END AS a,
                   CASE WHEN $4 THEN "offset" ELSE "offset"-greatest(0,total-$3) END AS z
            FROM sized WHERE total-("offset"-first+1) < $3
        )
        SELECT m.* FROM picked k
        CROSS JOIN LATERAL (
            SELECT * FROM jpgmq.log_%1$s
            WHERE partition_id=k.partition AND last_offset=k."offset" AND slot=k.slot LIMIT 1
        ) l
        CROSS JOIN LATERAL jpgmq.expand_messages(l.partition_id,l.base_offset,l.appended_at,l.keys,l.vals,l.headers) m
        WHERE m."offset" BETWEEN k.a AND k.z %4$s
        ORDER BY %5$s', topic.id, direction, retained, contents, ordering)
    USING parts, starts, amount, backwards;
END
$$;

CREATE FUNCTION jpgmq.message_at(topic_name text, in_partition integer, wanted bigint)
RETURNS SETOF jpgmq.message LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    topic jpgmq.topics := jpgmq.find_topic(topic_name, ARRAY[in_partition]);
BEGIN
    IF in_partition IS NULL OR wanted IS NULL OR wanted < 0 THEN
        RAISE invalid_parameter_value USING MESSAGE = 'Give a partition and an offset, zero or more';
    END IF;
    RETURN QUERY SELECT * FROM jpgmq.read_messages(topic, ARRAY[in_partition], ARRAY[wanted], 1, false) m
        WHERE m."offset" = wanted;
END
$$;

CREATE FUNCTION jpgmq.latest_messages(topic_name text, amount integer, in_partition integer DEFAULT NULL)
RETURNS SETOF jpgmq.message LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    topic jpgmq.topics := jpgmq.find_topic(topic_name, ARRAY[in_partition]);
BEGIN
    RETURN QUERY SELECT * FROM jpgmq.read_messages(topic,
        CASE WHEN in_partition IS NULL THEN ARRAY(SELECT generate_series(0, topic.partitions - 1))
             ELSE ARRAY[in_partition] END, NULL, amount, in_partition IS NULL);
END
$$;

-- Halve the offsets of every partition until one place is left where the
-- time passes from before the wanted one to at or after it. Times rise with
-- the offsets because a row takes its time while holding its head. If the
-- clock was set back there can be several such places. Each round at least
-- halves what is left, whatever it finds, so the search always ends.
CREATE FUNCTION jpgmq.search_times(topic jpgmq.topics, parts integer[], times timestamptz[])
RETURNS TABLE (partition integer, "offset" bigint, "time" timestamptz) LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET jit = off AS $$
DECLARE
    beginning text := 'f.expired_to';
    retained text := '';
BEGIN
    IF array_position(parts, NULL) IS NOT NULL OR array_position(times, NULL) IS NOT NULL
        OR cardinality(parts) <> cardinality(times) THEN
        RAISE invalid_parameter_value USING MESSAGE = 'Give a time for every partition';
    END IF;
    IF topic.cleanup_policy = 'DELETE' THEN
        beginning := format('coalesce((SELECT base_offset FROM jpgmq.log_%s
            WHERE partition_id=w.p ORDER BY last_offset LIMIT 1),h.next_offset)', topic.id);
    ELSE
        retained := format('(SELECT record_offset AS first, record_offset AS last, appended_at AS stamp
            FROM jpgmq.latest_%s
            WHERE partition_id=s.p AND record_offset>=(s.low+s.high)/2 AND record_offset<s.floor
            ORDER BY record_offset LIMIT 1) UNION ALL', topic.id);
    END IF;
    RETURN QUERY EXECUTE format('
        WITH RECURSIVE search AS (
            SELECT w.p, w.wanted, f.compacted_to AS floor, %2$s AS low, h.next_offset AS high,
                   NULL::bigint AS found, NULL::timestamptz AS stamp
            FROM unnest($1,$2) w(p,wanted)
            JOIN jpgmq.heads h ON h.topic_id=%1$s AND h.partition_id=w.p
            LEFT JOIN jpgmq.floors f ON f.topic_id=%1$s AND f.partition_id=w.p
            UNION ALL
            SELECT s.p, s.wanted, s.floor,
                   CASE WHEN r.stamp<s.wanted THEN r.last+1 ELSE s.low END,
                   CASE WHEN r.stamp<s.wanted THEN s.high ELSE least(r.first,(s.low+s.high)/2) END,
                   CASE WHEN r.stamp<s.wanted THEN s.found ELSE r.first END,
                   CASE WHEN r.stamp<s.wanted THEN s.stamp ELSE r.stamp END
            FROM search s LEFT JOIN LATERAL (
                SELECT * FROM (%3$s (
                    SELECT base_offset AS first, last_offset AS last, appended_at AS stamp FROM jpgmq.log_%1$s
                    WHERE partition_id=s.p AND last_offset>=greatest((s.low+s.high)/2,s.floor)
                    ORDER BY last_offset LIMIT 1
                )) next ORDER BY last LIMIT 1
            ) r ON true
            WHERE s.low<s.high
        )
        SELECT p, found, stamp FROM search WHERE low>=high ORDER BY p', topic.id, beginning, retained)
    USING parts, times;
END
$$;

CREATE FUNCTION jpgmq.offsets_for_times(topic_name text, wanted timestamptz, in_partition integer DEFAULT NULL)
RETURNS TABLE (partition integer, "offset" bigint, "time" timestamptz) LANGUAGE sql
BEGIN ATOMIC
    SELECT o.* FROM jpgmq.find_topic(topic_name, ARRAY[in_partition]) t CROSS JOIN LATERAL (
        SELECT CASE WHEN in_partition IS NULL THEN ARRAY(SELECT generate_series(0, t.partitions - 1))
            ELSE ARRAY[in_partition] END AS parts
    ) p CROSS JOIN LATERAL jpgmq.search_times(t, parts, array_fill(wanted, ARRAY[cardinality(parts)])) o;
END;

-- The locks of the first statement last until the end of the transaction,
-- so no table can be emptied between the search and the reading.
CREATE FUNCTION jpgmq.messages_since(topic_name text, since timestamptz, amount integer, in_partition integer DEFAULT NULL)
RETURNS SETOF jpgmq.message LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    parts integer[];
    starts bigint[];
BEGIN
    SELECT coalesce(array_agg(o.partition),'{}'), coalesce(array_agg(o."offset"),'{}') INTO parts, starts
    FROM jpgmq.offsets_for_times(topic_name, since, in_partition) o WHERE o."offset" IS NOT NULL;
    RETURN QUERY SELECT * FROM jpgmq.read_messages(jpgmq.find_topic(topic_name, NULL), parts, starts, amount, in_partition IS NULL);
END
$$;

CREATE VIEW jpgmq.compaction AS
SELECT t.name AS topic, f.partition_id AS partition, f.compacted_to, f.forgotten_to, f.live_keys,
       h.next_offset-f.compacted_to AS pending, f.fold_error, f.fold_failures, f.fold_retry_at
FROM jpgmq.floors f JOIN jpgmq.topics t ON t.id=f.topic_id
JOIN jpgmq.heads h USING (topic_id,partition_id);

CREATE TABLE jpgmq.groups (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name text COLLATE "C" NOT NULL UNIQUE
);

CREATE TABLE jpgmq.members (
    group_id bigint NOT NULL,
    member_id uuid NOT NULL,
    topics bigint[] NOT NULL CHECK (cardinality(topics)>0),
    server_started timestamptz NOT NULL DEFAULT pg_postmaster_start_time(),
    lease_until timestamptz NOT NULL,
    rebalance boolean NOT NULL DEFAULT false,
    PRIMARY KEY (group_id, member_id)
) WITH (fillfactor = 70);

CREATE TABLE jpgmq.assignments (
    group_id bigint NOT NULL,
    topic_id bigint NOT NULL,
    partition_id integer NOT NULL CHECK (partition_id >= 0),
    member_id uuid,
    next_member_id uuid,
    generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    position bigint NOT NULL CHECK (position >= 0),
    start_floor bigint,
    start_target bigint,
    eligible boolean,
    restarts bigint,
    PRIMARY KEY (group_id, topic_id, partition_id)
) WITH (fillfactor = 60);

CREATE INDEX pending_transfers ON jpgmq.assignments (group_id,member_id) WHERE next_member_id IS NOT NULL;

CREATE TABLE jpgmq.segments (
    topic_id bigint NOT NULL,
    number bigint NOT NULL,
    closed_at timestamptz,
    ends bigint[],
    PRIMARY KEY (topic_id, number)
);

CREATE FUNCTION jpgmq.delete_topic(topic_name text) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE t jpgmq.topics; m jpgmq.members;
BEGIN
    IF current_user <> (SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname='jpgmq') THEN
        RAISE insufficient_privilege USING MESSAGE='Run delete_topic as the owner of schema jpgmq';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'Deleting a topic requires READ COMMITTED';
    END IF;
    SELECT * INTO t FROM jpgmq.topics WHERE name=topic_name FOR UPDATE;
    IF NOT FOUND THEN RAISE undefined_object USING MESSAGE=format('Topic %L not found', topic_name); END IF;
    IF EXISTS (SELECT FROM jpgmq.members WHERE t.id=ANY(topics) AND server_started=pg_postmaster_start_time()
               AND lease_until>clock_timestamp()) THEN
        RAISE object_in_use USING MESSAGE=format('Close consumers of topic %L first', topic_name);
    END IF;
    EXECUTE format('DROP VIEW jpgmq.%I', CASE WHEN length(t.name)<=54 THEN 'messages_'||t.name
        ELSE 'messages_'||left(t.name,53-length(t.id::text))||'$'||t.id::text END);
    EXECUTE format('DROP TABLE jpgmq.log_%s', t.id);
    IF t.cleanup_policy<>'DELETE' THEN
        EXECUTE format('LOCK TABLE jpgmq.latest_%s IN ACCESS EXCLUSIVE MODE NOWAIT', t.id);
        EXECUTE format('DROP TABLE jpgmq.latest_%s', t.id);
    END IF;
    DELETE FROM jpgmq.heads WHERE topic_id=t.id;
    FOR m IN SELECT * FROM jpgmq.members WHERE t.id=ANY(topics) ORDER BY group_id,member_id FOR UPDATE LOOP
        IF m.server_started=pg_postmaster_start_time() AND m.lease_until>clock_timestamp() THEN
            RAISE object_in_use USING MESSAGE=format('Close consumers of topic %L first', topic_name);
        END IF;
    END LOOP;
    DELETE FROM jpgmq.members WHERE t.id=ANY(topics);
    DELETE FROM jpgmq.assignments WHERE topic_id=t.id;
    DELETE FROM jpgmq.segments WHERE topic_id=t.id;
    DELETE FROM jpgmq.floors WHERE topic_id=t.id;
    DELETE FROM jpgmq.topics WHERE id=t.id;
END $$;

CREATE FUNCTION jpgmq.delete_group(group_name text, topic_name text DEFAULT NULL) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE g bigint; t bigint; m jpgmq.members;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'Deleting a group requires READ COMMITTED';
    END IF;
    SELECT id INTO g FROM jpgmq.groups WHERE name=group_name FOR UPDATE;
    IF NOT FOUND THEN RAISE undefined_object USING MESSAGE=format('Group %L not found', group_name); END IF;
    IF topic_name IS NOT NULL THEN t := (jpgmq.find_topic(topic_name, NULL)).id; END IF;
    FOR m IN SELECT * FROM jpgmq.members WHERE group_id=g ORDER BY member_id FOR UPDATE LOOP
        IF m.server_started=pg_postmaster_start_time() AND m.lease_until>clock_timestamp() THEN
            RAISE object_in_use USING MESSAGE=format('Close members of group %L first', group_name);
        END IF;
    END LOOP;
    DELETE FROM jpgmq.assignments WHERE group_id=g AND (t IS NULL OR topic_id=t);
    IF t IS NULL THEN
        DELETE FROM jpgmq.members WHERE group_id=g;
        DELETE FROM jpgmq.groups WHERE id=g;
    END IF;
END $$;
REVOKE EXECUTE ON FUNCTION jpgmq.delete_topic, jpgmq.delete_group FROM PUBLIC;

CREATE FUNCTION jpgmq.guard_topic() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        IF to_regclass(format('jpgmq.log_%s', OLD.id)) IS NULL AND
           to_regclass(format('jpgmq.latest_%s', OLD.id)) IS NULL THEN RETURN OLD; END IF;
        RAISE EXCEPTION 'Topic % still has tables. Use jpgmq.delete_topic instead', OLD.name;
    END IF;
    IF (OLD.id,OLD.name,OLD.partitions,OLD.partitioner,OLD.slots,OLD.compression,OLD.key_lookup,OLD.cleanup_policy='DELETE') =
       (NEW.id,NEW.name,NEW.partitions,NEW.partitioner,NEW.slots,NEW.compression,NEW.key_lookup,NEW.cleanup_policy='DELETE')
    THEN RETURN NEW; END IF;
    RAISE EXCEPTION 'This setting of topic % is fixed at creation', OLD.name;
END $$;
CREATE TRIGGER guard_topic BEFORE DELETE OR UPDATE OF id,name,partitions,partitioner,slots,compression,key_lookup,cleanup_policy
    ON jpgmq.topics FOR EACH ROW EXECUTE FUNCTION jpgmq.guard_topic();

-- first_offset is Kafka's beginning offset. For a time-based topic that is
-- where the last emptied segment ended.
CREATE VIEW jpgmq.partitions AS
SELECT t.id AS topic_id, t.name AS topic, h.partition_id AS partition,
       coalesce(f.expired_to, s.ends[h.partition_id+1], 0) AS first_offset, h.next_offset AS head,
       h.next_offset - coalesce(f.compacted_to-f.live_keys, s.ends[h.partition_id+1], 0) AS messages
FROM jpgmq.heads h
JOIN jpgmq.topics t ON t.id=h.topic_id
LEFT JOIN jpgmq.floors f USING (topic_id,partition_id)
LEFT JOIN jpgmq.segments s ON s.topic_id=t.id AND s.number=t.first_segment-1;

-- Settings that a policy ignores are null. An interval cannot hold the
-- longest settings.
CREATE VIEW jpgmq.topic_overview AS
SELECT t.id AS topic_id, t.name AS topic, t.partitions, t.cleanup_policy, p.messages,
       CASE WHEN t.cleanup_policy<>'COMPACT' THEN d.retention END AS retention,
       CASE WHEN t.cleanup_policy<>'DELETE' THEN d.min_lag END AS min_compaction_lag,
       CASE WHEN t.cleanup_policy<>'DELETE' THEN d.max_lag END AS max_compaction_lag,
       CASE WHEN t.cleanup_policy<>'DELETE' THEN t.min_cleanable_dirty_ratio END AS min_cleanable_dirty_ratio,
       CASE WHEN t.cleanup_policy<>'DELETE' THEN d.markers END AS delete_retention,
       t.partitioner, t.compression, t.key_lookup, t.slots AS segments, t.max_message_bytes
FROM jpgmq.topics t
CROSS JOIN LATERAL (SELECT sum(messages)::bigint AS messages FROM jpgmq.partitions WHERE topic_id=t.id) p
CROSS JOIN LATERAL (
    SELECT justify_hours(least(t.retention_millis,9000000000000000)*interval '1 millisecond') AS retention,
           justify_hours(least(t.min_compaction_lag_millis,9000000000000000)*interval '1 millisecond') AS min_lag,
           justify_hours(least(t.max_compaction_lag_millis,9000000000000000)*interval '1 millisecond') AS max_lag,
           justify_hours(least(t.delete_retention_millis,9000000000000000)*interval '1 millisecond') AS markers
) d;

CREATE VIEW jpgmq.consumer_lag AS
SELECT g.name AS group_name, p.topic, p.partition, a.member_id, a.next_member_id,
       a.position, p.first_offset, p.head, p.head - a.position AS distance, m.lease_until,
       a.start_floor, a.start_target, a.restarts, f.compacted_to, f.forgotten_to,
       CASE WHEN a.eligible THEN greatest(0, greatest(a.start_target,f.compacted_to)-a.position) END AS rebuild_distance,
       a.eligible AND a.position>=a.start_target AND a.position>=f.compacted_to AS caught_up
FROM jpgmq.assignments a
JOIN jpgmq.groups g ON g.id=a.group_id
JOIN jpgmq.partitions p ON p.topic_id=a.topic_id AND p.partition=a.partition_id
LEFT JOIN jpgmq.floors f ON f.topic_id=a.topic_id AND f.partition_id=a.partition_id
LEFT JOIN jpgmq.members m ON m.group_id=a.group_id AND m.member_id=a.member_id;

-- Return the exclusive end of a contiguous prefix. Bound the cursor even
-- for one message per row. A first row always fits a reduced budget.
CREATE FUNCTION jpgmq.fold_end(t jpgmq.topics, part integer, a bigint, stop_at bigint)
RETURNS bigint LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    r record;
    z bigint := a;
    used bigint := 0;
    budget bigint := 67108864::bigint * t.pass_limit / 100000;
BEGIN
    FOR r IN EXECUTE format('
        SELECT base_offset, last_offset, bytes, appended_at FROM jpgmq.log_%s
        WHERE partition_id=$1 AND last_offset >= $2 AND last_offset < $3
        ORDER BY last_offset LIMIT $4', t.id)
        USING part, a, stop_at, t.pass_limit
    LOOP
        IF r.base_offset <> z THEN
            RAISE EXCEPTION 'Gap in partition % at offset %', part, z;
        END IF;
        IF z > a AND (r.last_offset-a >= t.pass_limit OR used+r.bytes > budget) THEN RETURN z; END IF;
        IF extract(epoch FROM statement_timestamp()-r.appended_at)*1000 < t.min_compaction_lag_millis THEN
            RETURN z;
        END IF;
        used := used+r.bytes;
        z := r.last_offset+1;
        IF z-a >= t.pass_limit OR used >= budget THEN RETURN z; END IF;
    END LOOP;
    IF z <> stop_at THEN RAISE EXCEPTION 'Missing log tail in partition % at offset %', part, z; END IF;
    RETURN z;
END
$$;

-- The only intermediate between these two scans is one byte per position.
-- Even a badly underestimated sort/hash cannot carry values to disk.
CREATE FUNCTION jpgmq.fold(t jpgmq.topics, part integer, a bigint, z bigint)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    winners bytea;
    expected bigint;
    written bigint;
    added bigint;
BEGIN
    EXECUTE format('
        WITH last_per_key AS (
            SELECT max(l.base_offset+u.n-1) AS pos
            FROM jpgmq.log_%s l, unnest(l.keys) WITH ORDINALITY u(k,n)
            WHERE l.partition_id=$1 AND l.last_offset >= $2 AND l.last_offset < $3
            GROUP BY u.k
        ), gaps AS (
            SELECT pos, (pos-lag(pos,1,$2-1) OVER (ORDER BY pos)-1)::int AS skipped FROM last_per_key
        )
        SELECT convert_to(string_agg(repeat(''0'',skipped)||''1'', '''' ORDER BY pos), ''UTF8''), count(*) FROM gaps',
        t.id) INTO winners, expected USING part, a, z;
    IF octet_length(winners) IS DISTINCT FROM z-a THEN RAISE EXCEPTION 'Incomplete winner set'; END IF;

    EXECUTE format('
        WITH put AS (
            INSERT INTO jpgmq.latest_%1$s AS dest
            SELECT u.pos, u.appended_at, statement_timestamp(), $1,
                   substr(sha256(u.k),1,16), u.k, u.v, u.h
            FROM (
                -- ProjectSet streams the arrays in parallel. A Function Scan
                -- in FROM can spool even one large row beyond work_mem.
                SELECT generate_series(base_offset,last_offset) AS pos, appended_at,
                       unnest(keys) AS k, unnest(vals) AS v, unnest(headers) AS h
                FROM jpgmq.log_%1$s
                WHERE partition_id=$1 AND last_offset >= $2 AND last_offset < $3
            ) u
            WHERE get_byte($4,(u.pos-$2)::int)=ascii(''1'')
            ON CONFLICT (partition_id,key_hash) DO UPDATE SET
                record_offset=excluded.record_offset, appended_at=excluded.appended_at,
                compacted_at=excluded.compacted_at, value=excluded.value, headers=excluded.headers
            WHERE dest.key = excluded.key
            RETURNING old.record_offset IS NULL AS added
        )
        SELECT count(*), count(*) FILTER (WHERE added) FROM put', t.id)
        INTO written, added USING part, a, z, winners;
    IF written <> expected THEN
        RAISE EXCEPTION 'Key identity collision or incomplete fold in partition % at offset %', part, a;
    END IF;
    UPDATE jpgmq.floors SET compacted_to=z, live_keys=live_keys+added, waiting_since=NULL,
        fold_retry_at=NULL, fold_error=NULL, fold_failures=0
    WHERE topic_id=t.id AND partition_id=part AND compacted_to=a;
    IF NOT FOUND THEN RAISE EXCEPTION 'Compaction boundary changed'; END IF;
EXCEPTION WHEN cardinality_violation THEN
    RAISE EXCEPTION 'Key identity collision in partition % at offset %', part, a;
END
$$;

CREATE FUNCTION jpgmq.should_turn(t jpgmq.topics) RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    dirty numeric;
    live numeric;
    elapsed numeric;
    has_data boolean;
    full_size boolean;
BEGIN
    SELECT sum(h.next_offset-f.compacted_to), sum(f.live_keys), bool_or(h.next_offset>h.segment_start)
    INTO dirty, live, has_data
    FROM jpgmq.heads h JOIN jpgmq.floors f USING (topic_id,partition_id) WHERE h.topic_id=t.id;
    IF NOT has_data THEN RETURN false; END IF;
    elapsed := extract(epoch FROM clock_timestamp()-t.opened_at)*1000;
    IF elapsed >= t.max_compaction_lag_millis OR
        (t.cleanup_policy='COMPACT_DELETE' AND elapsed*(t.slots-2) >= t.retention_millis) THEN RETURN true; END IF;
    IF dirty < (dirty+live)*t.min_cleanable_dirty_ratio THEN RETURN false; END IF;
    IF dirty >= 10000 THEN RETURN true; END IF;
    -- At most 9999 dirty rows. Seek past an already folded but busy leaf.
    EXECUTE format('
        SELECT coalesce(sum(r.bytes),0) >= 67108864 FROM jpgmq.floors f
        CROSS JOIN LATERAL (
            SELECT bytes FROM jpgmq.log_%s l
            WHERE l.partition_id=f.partition_id AND l.last_offset>=f.compacted_to OFFSET 0
        ) r WHERE f.topic_id=$1',t.id) INTO full_size USING t.id;
    RETURN full_size;
END
$$;

-- Inspect one indexed entry per partition. A partial index separates
-- markers from live values, even when there are no markers at all.
CREATE FUNCTION jpgmq.next_expiry(t jpgmq.topics, markers boolean,
    OUT part integer, OUT observe boolean, OUT deadline timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    r record;
    paused integer[];
    stamp timestamptz;
    delay_ms bigint := CASE WHEN markers THEN t.delete_retention_millis ELSE t.retention_millis END;
BEGIN
    IF t.retries IS NOT NULL THEN
        SELECT array_agg(e.part) INTO paused FROM unnest(t.retries) e
        WHERE e.stage=CASE WHEN markers THEN 2 ELSE 3 END AND e.due>statement_timestamp();
    END IF;
    FOR r IN EXECUTE format('
        SELECT f.partition_id, f.marker_seen_to, f.marker_seen_at, m.record_offset, m.stamp
        FROM jpgmq.floors f
        CROSS JOIN LATERAL (
            SELECT record_offset, %s AS stamp FROM jpgmq.latest_%s
            WHERE partition_id=f.partition_id %s ORDER BY record_offset LIMIT 1
        ) m WHERE f.topic_id=$1
        ORDER BY f.partition_id<$2, f.partition_id',
        CASE WHEN markers THEN 'compacted_at' ELSE 'appended_at' END, t.id,
        CASE WHEN markers THEN 'AND value IS NULL' ELSE '' END)
        USING t.id, CASE WHEN markers THEN t.marker_partition ELSE t.age_partition END
    LOOP
        CONTINUE WHEN r.partition_id=ANY(paused);
        -- A compaction statement may have spent arbitrarily long committing.
        -- Start a cohort's minimum visible lifetime only after seeing it commit.
        observe := markers AND delay_ms>0 AND r.record_offset>=r.marker_seen_to;
        stamp := CASE WHEN markers AND delay_ms>0 THEN greatest(r.marker_seen_at,r.stamp) ELSE r.stamp END;
        IF observe OR extract(epoch FROM statement_timestamp()-stamp)*1000 >= delay_ms THEN
            part := r.partition_id;
            RETURN;
        END IF;
        IF delay_ms<=3153600000000 THEN
            deadline := least(deadline, stamp + interval '1 millisecond' * delay_ms);
        END IF;
    END LOOP;
END
$$;

CREATE FUNCTION jpgmq.expire_prefix(t jpgmq.topics, part integer, markers boolean)
RETURNS integer LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    delay_ms bigint := CASE WHEN markers THEN t.delete_retention_millis ELSE t.retention_millis END;
    bound bigint;
    expected integer;
    removed integer;
    z bigint;
BEGIN
    SELECT CASE WHEN markers AND delay_ms>0 THEN marker_seen_to ELSE compacted_to END INTO STRICT bound
    FROM jpgmq.floors WHERE topic_id=t.id AND partition_id=part;
    EXECUTE format('
        WITH candidates AS MATERIALIZED (
            SELECT record_offset, key_hash, %1$s AS stamp FROM jpgmq.latest_%2$s
            WHERE partition_id=$1 AND record_offset<$2 %3$s ORDER BY record_offset LIMIT $3
        ), due AS MATERIALIZED (
            SELECT record_offset,key_hash FROM candidates
            WHERE record_offset < coalesce((
                SELECT min(record_offset) FROM candidates
                WHERE extract(epoch FROM statement_timestamp()-stamp)*1000 < $4
            ),$2)
        ), gone AS (
            DELETE FROM jpgmq.latest_%2$s l USING due d
            WHERE l.partition_id=$1 AND l.key_hash=d.key_hash AND l.record_offset=d.record_offset %3$s
            RETURNING l.record_offset
        )
        SELECT (SELECT count(*) FROM due), count(*), max(record_offset)+1 FROM gone',
        CASE WHEN markers THEN 'compacted_at' ELSE 'appended_at' END, t.id,
        CASE WHEN markers THEN 'AND value IS NULL' ELSE '' END)
        INTO expected, removed, z USING part,bound,t.expiry_limit,delay_ms;
    IF removed<>expected OR removed=0 THEN RAISE EXCEPTION 'Expiry version changed in partition %',part; END IF;
    UPDATE jpgmq.floors SET live_keys=live_keys-removed,
        forgotten_to=CASE WHEN markers THEN z ELSE forgotten_to END,
        expired_to=CASE WHEN markers THEN expired_to ELSE z END
    WHERE topic_id=t.id AND partition_id=part;
    RETURN removed;
END
$$;

-- A singleton for the entire database. Only automatic passes need to
-- hold its lock across the work. No session state survives a transaction.
CREATE TABLE jpgmq.cleanup_clock (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    pass_number bigint NOT NULL DEFAULT 0,
    rest_until timestamptz NOT NULL DEFAULT '-infinity',
    looked_at timestamptz NOT NULL DEFAULT '-infinity',
    reported_at timestamptz NOT NULL DEFAULT '-infinity'
);
INSERT INTO jpgmq.cleanup_clock DEFAULT VALUES;

-- A shorter queue is not evidence of spare capacity until one pass
-- could absorb it. One sample per fold, independent of worker identity.
CREATE FUNCTION jpgmq.next_rest(factor numeric, previous numeric, pending numeric, budget integer)
RETURNS numeric IMMUTABLE LANGUAGE sql
RETURN CASE WHEN pending <= budget THEN 10
            WHEN pending > previous THEN
                CASE WHEN factor > 1 THEN trunc(factor/2) ELSE greatest(0.25,factor/2) END
            ELSE factor END;

-- A short rest belongs to active work. A locked or inaccessible topic
-- cannot renew its influence without folding. Age out a sample after
-- ten times the automatic cancellation threshold.
CREATE FUNCTION jpgmq.rest_delay(started timestamptz, finished timestamptz)
RETURNS double precision STABLE LANGUAGE sql
BEGIN ATOMIC
    SELECT least(20000,greatest(1,extract(epoch FROM finished-started)*1000*coalesce(min(rest_factor),10)))
    FROM jpgmq.topics WHERE cleanup_policy<>'DELETE' AND idle_leaf IS NULL
      AND attempts=0 AND last_error IS NULL
      AND last_fold BETWEEN finished-interval '20 seconds' AND finished;
END;

-- Check every table we can touch, including slots addressed directly by name.
-- Missing relations still reach the step's error path.
CREATE FUNCTION jpgmq.can_clean(t jpgmq.topics) RETURNS boolean STABLE
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    RETURN NOT EXISTS (
        SELECT FROM pg_class WHERE pg_get_userbyid(relowner)<>current_user AND oid=ANY(ARRAY(
            SELECT to_regclass(format('jpgmq.log_%s_%s',t.id,i))::oid FROM generate_series(0,t.slots-1) i
            UNION ALL SELECT to_regclass(format('jpgmq.log_%s',t.id))::oid
            UNION ALL SELECT to_regclass(format('jpgmq.latest_%s',t.id))::oid WHERE t.cleanup_policy<>'DELETE'
        ))
    );
END
$$;

-- The candidate scan is a hint. Recompute every transition after locking the
-- topic, in fresh snapshots of this volatile function.
-- CALL avoids compiling even the outer function scan at jit_above_cost=0.
CREATE PROCEDURE jpgmq.maintain(after_id bigint, goal_ms integer, automatic boolean, OUT result text[])
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp SET jit = off AS $$
DECLARE
    waiting numeric;
    failure text;
    rest_ms double precision;
    report boolean;
    ticket bigint;
    done text;
    t jpgmq.topics;
    oldest timestamptz;
    leaf text;
    p integer;
    reason text;
    retry boolean := false;
    previous_timeout text;
    action text;
    phase integer;
    draining boolean;
    ready_to_empty boolean;
    a bigint;
    z bigint;
    stop_at bigint;
    attempted integer;
    active regclass;
    inserts bigint;
    stamp timestamptz;
    expiry record;
    wake timestamptz;
    expiry_at timestamptz;
    quiet integer;
    elapsed numeric;
    capacity numeric;
    previous integer;
    paused_folds integer[] := '{}';
    paused_scans integer[];
    fault jpgmq.cleanup_retry;
    pending_retries jpgmq.cleanup_retry[];
    deferred boolean;
    step_error text;
    problem text;
    consecutive integer;
    tick jpgmq.cleanup_clock;
    max_rest constant interval := interval '20 seconds';
    candidate bigint;
    ends bigint[];
    amount bigint := 0;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' OR pg_is_in_recovery() THEN
        RAISE EXCEPTION 'Maintenance requires READ COMMITTED on the primary';
    END IF;
    IF automatic THEN
        SELECT * INTO tick FROM jpgmq.cleanup_clock;
        ticket := tick.pass_number;
        stamp := clock_timestamp();
        IF tick.rest_until>stamp AND tick.rest_until<=stamp+max_rest THEN
            result := ARRAY['rest',(extract(epoch FROM tick.rest_until-stamp)*1000)::text,'ticket',ticket::text];
            RETURN;
        END IF;
    END IF;
    -- Probe ownership only after locking a due topic. Keep the sorted rows narrow.
    FOR candidate IN
        SELECT x.id FROM jpgmq.topics x
        WHERE CASE WHEN x.cleanup_policy <> 'DELETE' THEN
            x.next_run <= statement_timestamp() OR
            (x.idle_leaf IS NOT NULL AND pg_stat_get_tuples_inserted(x.idle_leaf) <> x.idle_inserts)
        ELSE x.next_run <= statement_timestamp() AND (
            x.last_error IS NOT NULL OR
            EXISTS (SELECT FROM jpgmq.segments s WHERE s.topic_id=x.id AND
                (s.closed_at IS NULL OR (s.number=x.first_segment AND
                    extract(epoch FROM statement_timestamp()-s.closed_at)*1000 >= x.retention_millis))) OR
            (x.write_segment-x.first_segment < x.slots-1 AND
                extract(epoch FROM statement_timestamp()-x.opened_at)*1000*(x.slots-2) >= x.retention_millis AND
                EXISTS (SELECT FROM jpgmq.heads h WHERE h.topic_id=x.id AND h.next_offset>h.segment_start))
        ) END
        ORDER BY x.id <= after_id, x.id
    LOOP
        SELECT * INTO t FROM jpgmq.topics x WHERE x.id=candidate
        FOR NO KEY UPDATE SKIP LOCKED;
        EXIT WHEN FOUND AND jpgmq.can_clean(t);
        t := NULL;
    END LOOP;
    IF t.id IS NULL THEN
        -- A retry on any topic can fall just after the shared rest.
        -- This hint must never become a database-wide deadline.
        IF automatic AND after_id>0 THEN
            SELECT greatest(1,extract(epoch FROM min(next_run)-clock_timestamp())*1000)
            INTO rest_ms FROM jpgmq.topics
            WHERE next_run>statement_timestamp() AND isfinite(next_run) HAVING count(*)>0;
        END IF;
    ELSIF automatic THEN
        -- Recheck the deadline under the lock. Don't even lock this row
        -- on an idle scan: PostgreSQL logs row locks too.
        stamp := clock_timestamp();
        PERFORM FROM jpgmq.cleanup_clock
        WHERE rest_until<=stamp OR rest_until>stamp+max_rest FOR UPDATE SKIP LOCKED;
        IF NOT FOUND THEN result := '{}'; RETURN; END IF;
    END IF;

    <<step>>
    BEGIN
        IF t.id IS NULL THEN EXIT step; END IF;
        SELECT s.closed_at, s.ends INTO oldest, ends FROM jpgmq.segments s WHERE topic_id=t.id AND number=t.first_segment;
        IF t.cleanup_policy = 'DELETE' AND
            extract(epoch FROM clock_timestamp()-oldest)*1000 >= t.retention_millis THEN
            action := 'empty';
        ELSE
            SELECT EXISTS (SELECT FROM jpgmq.segments WHERE topic_id=t.id AND number=t.write_segment-1 AND closed_at IS NULL)
            INTO draining;
        END IF;
        IF t.cleanup_policy = 'DELETE' THEN
            IF draining THEN
                action := 'move';
            ELSIF action IS NULL AND t.write_segment-t.first_segment < t.slots-1 AND
                    extract(epoch FROM clock_timestamp()-t.opened_at)*1000*(t.slots-2) >= t.retention_millis AND
                    EXISTS (SELECT FROM jpgmq.heads WHERE topic_id=t.id AND next_offset>segment_start) THEN
                action := 'open';
            END IF;
        ELSE
            -- Statistics only wake a sleeping topic. Sample before checking
            -- the heads, and periodically check even if statistics are off.
            active := format('jpgmq.log_%s_%s',t.id,t.write_segment % t.slots)::regclass;
            inserts := pg_stat_get_tuples_inserted(active);
            quiet := CASE WHEN active=t.idle_leaf AND inserts=t.idle_inserts
                THEN least(60,2*t.idle_minutes) ELSE 1 END;
            wake := statement_timestamp()+quiet*interval '1 minute';
            IF t.retries IS NOT NULL THEN
                SELECT array_agg(e),
                       coalesce(array_agg(e.part) FILTER (WHERE e.stage=1 AND e.part IS NOT NULL AND e.due>statement_timestamp()),'{}'),
                       array_agg(e.stage) FILTER (WHERE e.part IS NULL AND e.due>statement_timestamp()),
                       least(wake,min(e.due) FILTER (WHERE e.due>statement_timestamp()))
                INTO pending_retries,paused_folds,paused_scans,wake FROM unnest(t.retries) e
                WHERE e.stage<>3 OR t.cleanup_policy='COMPACT_DELETE';
            END IF;
            FOR i IN 0..4 LOOP
                phase := (t.next_phase+i)%5;
                CONTINUE WHEN phase=ANY(paused_scans);
                IF phase=0 THEN
                    IF draining THEN
                        action := 'move';
                    ELSIF t.write_segment-t.first_segment < t.slots-1 AND jpgmq.should_turn(t) THEN
                        action := 'open';
                    END IF;
                ELSIF phase=1 AND oldest IS NOT NULL THEN
                    -- While the newest leaf drains, the first row it contains
                    -- for a moved head is the end of the closed prefix.
                    EXECUTE format('
                        SELECT f.partition_id, f.compacted_to, e.stop_at
                        FROM jpgmq.floors f JOIN jpgmq.heads h USING (topic_id,partition_id)
                        CROSS JOIN LATERAL (
                            SELECT CASE WHEN $2 AND h.segment=$3 THEN coalesce((
                                SELECT base_offset FROM jpgmq.log_%s l
                                WHERE l.partition_id=h.partition_id AND l.slot=$4 ORDER BY l.last_offset LIMIT 1
                            ),h.segment_start) ELSE h.segment_start END AS stop_at OFFSET 0
                        ) e
                        WHERE f.topic_id=$1 AND f.compacted_to<h.segment_start AND f.compacted_to<e.stop_at
                          AND f.partition_id<>ALL($7)
                          AND (f.fold_retry_at IS NULL OR f.fold_retry_at<=statement_timestamp())
                          AND (f.waiting_since IS NULL OR extract(epoch FROM statement_timestamp()-f.waiting_since)*1000 >= $5)
                        ORDER BY f.partition_id<$6, f.partition_id LIMIT 1', t.id)
                    INTO p, a, stop_at USING t.id, draining, t.write_segment, (t.write_segment-1)%t.slots,
                        t.min_compaction_lag_millis, t.fold_partition, paused_folds;
                    IF p IS NOT NULL THEN
                        attempted := least(t.pass_limit,stop_at-a);
                        z := jpgmq.fold_end(t,p,a,stop_at);
                        IF z>a THEN
                            attempted := z-a;
                            PERFORM jpgmq.fold(t,p,a,z);
                            amount := z-a;
                            action := 'fold';
                        ELSE
                            EXECUTE format('SELECT appended_at FROM jpgmq.log_%s
                                WHERE partition_id=$1 AND last_offset >= $2 ORDER BY last_offset LIMIT 1', t.id)
                            INTO STRICT stamp USING p, a;
                            UPDATE jpgmq.floors SET waiting_since=stamp, fold_retry_at=NULL WHERE topic_id=t.id AND partition_id=p;
                            action := 'wait';
                        END IF;
                    END IF;
                ELSIF phase=2 OR (phase=3 AND t.cleanup_policy='COMPACT_DELETE') THEN
                    p := NULL;
                    SELECT * INTO expiry FROM jpgmq.next_expiry(t,phase=2);
                    expiry_at := least(expiry_at,expiry.deadline);
                    wake := least(wake,expiry.deadline);
                    IF expiry.part IS NOT NULL THEN
                        p := expiry.part;
                        IF expiry.observe THEN
                            UPDATE jpgmq.floors SET marker_seen_to=compacted_to,marker_seen_at=clock_timestamp()
                            WHERE topic_id=t.id AND partition_id=p;
                            action := 'observe';
                        ELSE
                            attempted := t.expiry_limit;
                            attempted := jpgmq.expire_prefix(t,p,phase=2);
                            amount := attempted;
                            action := 'expire';
                        END IF;
                    END IF;
                ELSIF phase=4 AND oldest IS NOT NULL THEN
                    EXECUTE format('
                        SELECT NOT EXISTS (
                            SELECT FROM jpgmq.floors f
                            CROSS JOIN LATERAL (
                                SELECT last_offset FROM jpgmq.log_%s l
                                WHERE l.slot=$2 AND l.partition_id=f.partition_id
                                ORDER BY last_offset DESC LIMIT 1
                            ) r WHERE f.topic_id=$1 AND r.last_offset >= f.compacted_to
                        )',t.id) INTO ready_to_empty USING t.id,t.first_segment%t.slots;
                    IF ready_to_empty THEN action := 'empty'; END IF;
                END IF;
                -- A complete expiry scan also retires retries made obsolete by a
                -- replacement, another expiry or a change of retention.
                IF pending_retries IS NOT NULL AND phase IN (1,2,3) THEN
                    SELECT array_agg(e) INTO pending_retries FROM unnest(pending_retries) e
                    WHERE e.stage<>phase OR e.due>statement_timestamp()
                       OR (e.part IS NOT NULL AND (
                           (phase=1 AND action IS DISTINCT FROM 'fold') OR (p IS NOT NULL AND e.part<>p)
                       ));
                END IF;
                EXIT WHEN action IS NOT NULL;
            END LOOP;
        END IF;
        IF action='empty' THEN
            leaf := format('jpgmq.log_%s_%s', t.id, t.first_segment % t.slots);
            previous_timeout := current_setting('lock_timeout');
            BEGIN
                PERFORM set_config('lock_timeout', '50ms', true);
                EXECUTE 'LOCK TABLE ' || leaf || ' IN ACCESS EXCLUSIVE MODE' ||
                    CASE WHEN t.attempts < 10 THEN ' NOWAIT' ELSE '' END;
                EXECUTE 'TRUNCATE TABLE ' || leaf;
                -- The emptied segment stays until the next one. Its end is
                -- the first retained offset, and the start of what goes now.
                WITH gone AS (
                    DELETE FROM jpgmq.segments s WHERE topic_id=t.id AND number<t.first_segment RETURNING number, s.ends
                )
                SELECT coalesce(sum(e),0) - coalesce((SELECT sum(b) FROM gone, unnest(gone.ends) b
                    WHERE number=t.first_segment-1),0)
                INTO amount FROM unnest(ends) e;
                UPDATE jpgmq.topics SET first_segment=first_segment+1 WHERE id=t.id;
            EXCEPTION WHEN lock_not_available THEN
                reason := leaf;
                retry := true;
            END;
            PERFORM set_config('lock_timeout', previous_timeout, true);
        ELSIF action='move' THEN
            -- One page of fixed-width head fields per pass on a standard build.
            -- Seek through the PK. The cursor is a hint, never proof of closure.
            WITH ready AS MATERIALIZED (
                SELECT partition_id FROM jpgmq.heads
                WHERE topic_id=t.id AND partition_id>=t.next_partition AND segment<t.write_segment
                ORDER BY partition_id LIMIT 256 FOR NO KEY UPDATE SKIP LOCKED
            ), moved AS (
                UPDATE jpgmq.heads h SET segment=t.write_segment, segment_start=h.next_offset, first_append=NULL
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
                    UPDATE jpgmq.segments SET closed_at=clock_timestamp(),
                        ends=ARRAY(SELECT segment_start FROM jpgmq.heads WHERE topic_id=t.id ORDER BY partition_id)
                    WHERE topic_id=t.id AND number=t.write_segment-1;
                    IF t.write_segment-t.first_segment = t.slots-1 THEN
                        reason := CASE WHEN t.cleanup_policy='DELETE' THEN 'retention' ELSE 'compaction' END ||
                            ' of segment ' || t.first_segment;
                    END IF;
                END IF;
            END IF;
        ELSIF action='open' THEN
            INSERT INTO jpgmq.segments(topic_id, number) VALUES (t.id,t.write_segment);
            UPDATE jpgmq.topics SET write_segment=write_segment+1, opened_at=clock_timestamp() WHERE id=t.id;
        END IF;

        IF t.cleanup_policy <> 'DELETE' THEN
            IF action IS NULL THEN
                SELECT least(wake, min(fold_retry_at), min(waiting_since + interval '1 millisecond' *
                    least(t.min_compaction_lag_millis, 3153600000000))) INTO wake
                FROM jpgmq.floors WHERE topic_id=t.id AND partition_id<>ALL(paused_folds)
                    AND array_position(paused_scans,1) IS NULL;
                IF t.write_segment-t.first_segment < t.slots-1 AND
                    EXISTS (SELECT FROM jpgmq.heads WHERE topic_id=t.id AND next_offset>segment_start) THEN
                    wake := least(wake, t.opened_at + interval '1 millisecond' *
                        least(t.max_compaction_lag_millis, CASE WHEN t.cleanup_policy='COMPACT_DELETE'
                            THEN t.retention_millis::numeric/(t.slots-2) END, 3153600000000));
                END IF;
                IF oldest IS NOT NULL THEN reason := 'compaction of segment ' || t.first_segment; END IF;
            END IF;
            IF t.blocked_on IS NOT NULL AND (
                (t.blocked_on LIKE 'partition %' AND draining AND action<>'move') OR
                (t.blocked_on LIKE 'jpgmq.log_%' AND action<>'empty')
            ) THEN reason := t.blocked_on; END IF;
            -- Reserve time for variance, transport and commit. A short tail
            -- can grow a budget but cannot cut it unless it exceeded the goal.
            IF action IN ('fold','expire') THEN
                elapsed := greatest(0.001,extract(epoch FROM clock_timestamp()-statement_timestamp())*1000);
                previous := CASE WHEN action='fold' THEN t.pass_limit ELSE t.expiry_limit END;
                capacity := attempted::numeric*goal_ms/elapsed;
                capacity := greatest(1,least(100000,2*previous,capacity));
                IF elapsed<=goal_ms THEN capacity := greatest(previous,capacity); END IF;
            END IF;
            -- Sample the unprocessed offsets only after a fold. Include new
            -- arrivals in the open segment so a growing backlog is visible.
            IF action='fold' THEN
                SELECT sum(h.next_offset-f.compacted_to) INTO waiting
                FROM jpgmq.heads h JOIN jpgmq.floors f USING (topic_id,partition_id)
                WHERE h.topic_id=t.id;
            END IF;
            UPDATE jpgmq.topics SET
                last_attempt=clock_timestamp(),
                expiry_due=CASE WHEN action IS NULL THEN expiry_at END,
                next_phase=CASE WHEN action IS NULL THEN 0 ELSE (phase+1)%5 END,
                fold_partition=CASE WHEN action IN ('fold','wait') THEN p+1 ELSE fold_partition END,
                marker_partition=CASE WHEN phase=2 AND action IS NOT NULL THEN p+1 ELSE marker_partition END,
                age_partition=CASE WHEN phase=3 AND action IS NOT NULL THEN p+1 ELSE age_partition END,
                last_fold=CASE WHEN action='fold' THEN clock_timestamp() ELSE last_fold END,
                rest_factor=CASE WHEN action='fold' THEN jpgmq.next_rest(rest_factor,seen_waiting,waiting,capacity::int)
                                 ELSE rest_factor END,
                seen_waiting=coalesce(waiting,seen_waiting),
                pass_limit=CASE WHEN action='fold' THEN capacity::int ELSE pass_limit END,
                expiry_limit=CASE WHEN action='expire' THEN least(10000,capacity)::int ELSE expiry_limit END,
                idle_minutes=CASE WHEN action IS NULL THEN quiet ELSE 1 END,
                idle_leaf=CASE WHEN action IS NULL THEN active END,
                idle_inserts=CASE WHEN action IS NULL THEN inserts END,
                next_run=CASE WHEN retry THEN clock_timestamp()+interval '100 milliseconds'
                    WHEN action IS NULL THEN greatest(wake, statement_timestamp()+interval '1 millisecond')
                    ELSE '-infinity' END,
                blocked_on=reason, blocked_since=CASE WHEN reason IS NULL THEN NULL
                    WHEN reason=t.blocked_on THEN t.blocked_since ELSE clock_timestamp() END,
                attempts=CASE WHEN reason IS NULL THEN 0 WHEN reason=t.blocked_on
                    THEN least(t.attempts+retry::int,1000) ELSE retry::int END
            WHERE id=t.id;
        ELSE
            UPDATE jpgmq.topics SET last_attempt=clock_timestamp(), error_since=NULL,
                last_error=NULL, failures=0, blocked_on=reason,
                blocked_since=CASE WHEN reason IS NULL THEN NULL WHEN reason=t.blocked_on THEN t.blocked_since
                    ELSE clock_timestamp() END,
                attempts=CASE WHEN retry AND reason=t.blocked_on THEN least(t.attempts+1,1000)
                              WHEN retry THEN 1 ELSE 0 END,
                next_run=CASE WHEN retry THEN clock_timestamp()+interval '100 milliseconds' ELSE '-infinity' END
            WHERE id=t.id;
        END IF;
    EXCEPTION WHEN query_canceled OR OTHERS THEN
        failure := SQLSTATE || ' ' || SQLERRM;
        -- The subtransaction rolled back, including any apparent progress.
        pending_retries := t.retries;
        stamp := '-infinity';
        IF phase=1 AND attempted IS NOT NULL THEN
            UPDATE jpgmq.floors SET waiting_since=NULL,
                fold_error=CASE WHEN SQLSTATE='57014' THEN coalesce(fold_error,failure) ELSE failure END,
                fold_retry_at=clock_timestamp()+interval '1 second' * (1 << least(8,fold_failures)),
                fold_failures=least(fold_failures+1,10)
            WHERE ctid=(SELECT ctid FROM jpgmq.floors WHERE topic_id=t.id AND partition_id=p
                        FOR NO KEY UPDATE SKIP LOCKED);
            deferred := NOT FOUND;
        ELSIF phase IN (1,2,3) THEN
            -- With no partition yet, pause just this scan.
            deferred := true;
        ELSE
            step_error := failure;
            stamp := clock_timestamp()+interval '1 second' * (1 << least(8,t.failures));
        END IF;
        IF deferred THEN
            SELECT e.* INTO fault FROM unnest(pending_retries) e WHERE e.stage=phase AND e.part IS NOT DISTINCT FROM p;
            IF FOUND THEN pending_retries := array_remove(pending_retries,fault); END IF;
            consecutive := coalesce(fault.attempts,0);
            fault := (phase,p,clock_timestamp()+interval '1 second' * (1 << least(8,consecutive)),
                      least(consecutive+1,10),CASE WHEN SQLSTATE='57014' THEN coalesce(fault.message,failure) ELSE failure END);
            pending_retries := array_append(pending_retries,fault);
        END IF;
        UPDATE jpgmq.topics SET idle_leaf=NULL, last_attempt=clock_timestamp(),
            pass_limit=CASE WHEN SQLSTATE='57014' AND phase=1 AND attempted IS NOT NULL
                THEN greatest(1,least(pass_limit,attempted)/2) ELSE pass_limit END,
            expiry_limit=CASE WHEN SQLSTATE='57014' AND phase IN (2,3) AND attempted IS NOT NULL
                THEN greatest(1,expiry_limit/2) ELSE expiry_limit END,
            fold_partition=CASE WHEN phase=1 AND p IS NOT NULL THEN p+1 ELSE fold_partition END,
            next_phase=CASE WHEN phase IN (1,2,3) THEN phase+1 ELSE next_phase END,
            next_run=stamp
        WHERE id=t.id;
    END step;

    IF failure IS NOT NULL OR (t.cleanup_policy<>'DELETE' AND t.last_error IS NOT NULL) THEN
        -- Keep real errors ahead of cancellations. Counts are per failing job.
        WITH faults AS (
            SELECT fold_error AS msg, fold_failures AS n FROM jpgmq.floors
            WHERE topic_id=t.id AND fold_error IS NOT NULL
            UNION ALL SELECT e.message,e.attempts FROM unnest(pending_retries) e
            UNION ALL SELECT step_error,least(t.failures+1,10) WHERE step_error IS NOT NULL
        ), ranked AS (
            SELECT *, row_number() OVER (ORDER BY msg LIKE '57014 %', n DESC, msg) AS pos FROM faults
        )
        SELECT string_agg(msg,' | ' ORDER BY pos) FILTER (WHERE pos<=3) ||
               CASE WHEN count(*)>3 THEN format(' | %s more',count(*)-3) ELSE '' END, max(n)
        INTO problem,consecutive FROM ranked;
        UPDATE jpgmq.topics SET retries=pending_retries, last_error=problem, failures=coalesce(consecutive,0),
            error_since=CASE WHEN problem IS NOT NULL THEN coalesce(t.error_since,clock_timestamp()) END
        WHERE id=t.id;
    END IF;

    -- For metrics: the kind of work, its messages and the topic. A failed step
    -- may not have come to its action. Then the phase tells what it was about.
    IF t.id IS NOT NULL THEN
        IF failure IS NOT NULL THEN
            amount := 0;
            action := coalesce(action, (ARRAY['open','fold','expire','expire','empty'])[phase+1]);
        END IF;
        done := concat_ws(' ', CASE WHEN action='open' THEN 'turn' WHEN action='expire' AND phase=2 THEN 'expire_markers'
                WHEN action='expire' THEN 'expire_age' WHEN action IN ('move','fold','empty') THEN action ELSE 'check' END,
            CASE WHEN retry THEN 'blocked' ELSE amount::text END, t.name);
    END IF;

    -- Explicit workers never wait for or impose a rest. They too can
    -- publish a heartbeat or win the diagnostic interval when it is due.
    SELECT * INTO tick FROM jpgmq.cleanup_clock
    WHERE (automatic AND t.id IS NOT NULL) OR looked_at<=statement_timestamp()-interval '1 minute'
       OR looked_at>statement_timestamp()+max_rest
    FOR UPDATE SKIP LOCKED;
    IF FOUND THEN
        stamp := clock_timestamp();
        report := tick.reported_at<=stamp-interval '5 minutes' OR tick.reported_at>stamp+max_rest;
        IF automatic AND t.id IS NOT NULL THEN
            rest_ms := jpgmq.rest_delay(statement_timestamp(),stamp);
            ticket := tick.pass_number+1;
            tick.pass_number := ticket;
            tick.rest_until := stamp+rest_ms*interval '1 millisecond';
        END IF;
        UPDATE jpgmq.cleanup_clock SET looked_at=stamp, pass_number=tick.pass_number,
            reported_at=CASE WHEN report THEN stamp ELSE reported_at END, rest_until=tick.rest_until;
    END IF;
    result := ARRAY['id',t.id::text,'waiting',waiting::text,'failure',failure,'rest',rest_ms::text,
                    'report',report::text,'ticket',ticket::text,'done',done];
END
$$;

-- The view uses the first reservation in each active head. A segment
-- may have been open for years before the first append.
CREATE VIEW jpgmq.cleanup AS
WITH backlog AS (
    SELECT h.topic_id, min(h.first_append) AS first_append,
           sum(h.next_offset-coalesce(f.compacted_to,h.segment_start)) AS pending,
           sum(h.segment_start-f.compacted_to) AS unfolded,
           min(f.waiting_since) AS waiting_since,
           min(f.fold_retry_at) AS retry_at, sum(f.live_keys) AS live_keys
    FROM jpgmq.heads h LEFT JOIN jpgmq.floors f USING (topic_id,partition_id)
    GROUP BY h.topic_id
), deadlines AS (
    SELECT t.*, b.pending, b.unfolded, b.retry_at, s.closed_at,
           CASE WHEN b.first_append IS NOT NULL AND t.write_segment-t.first_segment<t.slots-1 THEN
               greatest(t.opened_at,b.first_append) + interval '1 millisecond' * least(
                   CASE WHEN t.cleanup_policy<>'COMPACT' THEN t.retention_millis::numeric/(t.slots-2) END,
                   CASE WHEN t.cleanup_policy<>'DELETE' THEN t.max_compaction_lag_millis END,
                   3153600000000) END AS turn_at,
           CASE WHEN t.cleanup_policy='DELETE' THEN
               s.closed_at + interval '1 millisecond' * least(t.retention_millis,3153600000000)
           WHEN b.unfolded>0 THEN coalesce(b.waiting_since,s.closed_at) +
               interval '1 millisecond' * least(t.min_compaction_lag_millis,3153600000000)
           ELSE s.closed_at END AS drain_at,
           CASE WHEN EXISTS (SELECT FROM jpgmq.segments m WHERE m.topic_id=t.id AND m.closed_at IS NULL)
               THEN t.opened_at END AS move_at
    FROM jpgmq.topics t JOIN backlog b ON b.topic_id=t.id
    LEFT JOIN jpgmq.segments s ON s.topic_id=t.id AND s.number=t.first_segment
), due AS (
    SELECT d.*, (SELECT looked_at FROM jpgmq.cleanup_clock) AS looked_at,
           (d.last_error IS NOT NULL AND (d.last_error NOT LIKE '57014 %' OR d.failures >= 3)) AS failing,
           least(turn_at,drain_at,move_at,expiry_due,
               CASE WHEN d.last_error IS NOT NULL AND (d.last_error NOT LIKE '57014 %' OR d.failures >= 3)
                    THEN d.error_since END,
               CASE WHEN attempts>0 THEN blocked_since END) AS deadline
    FROM deadlines d
)
SELECT name AS topic, cleanup_policy, pending, first_segment, write_segment,
       CASE WHEN deadline<=statement_timestamp() THEN deadline END AS overdue_since,
       CASE deadline WHEN error_since THEN 'retry' WHEN move_at THEN 'move heads'
           WHEN turn_at THEN 'rotate' WHEN expiry_due THEN 'expire keys'
           WHEN drain_at THEN CASE WHEN unfolded>0 THEN 'compact' ELSE 'empty segment' END
           WHEN blocked_since THEN 'retry lock' END AS work,
       CASE WHEN failing THEN 'failing'
            WHEN attempts>0 THEN 'blocked'
            WHEN deadline>statement_timestamp() OR deadline IS NULL THEN 'idle'
            WHEN looked_at<statement_timestamp()-interval '5 minutes' THEN 'no recent worker'
            WHEN deadline<=statement_timestamp()-interval '5 minutes'
                AND (last_attempt IS NULL OR last_attempt<statement_timestamp()-interval '5 minutes')
                THEN 'no progress'
            ELSE 'pending' END AS status,
       last_attempt, blocked_on, last_error, error_since, retry_at, looked_at
FROM due;

-- The pass claims the interval. Only after commit may its winner read the view.
CREATE PROCEDURE jpgmq.cleanup_report(OUT diagnostics text[])
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp SET jit = off AS $$
BEGIN
    SELECT coalesce(array_agg(format('%sCleanup for %s needs %s since %s (%s), pending=%s, blocker=%s. Inspect jpgmq.cleanup.',
        'SQLSTATE ' || last_error || ' - ', topic, work, overdue_since, status, pending, blocked_on)), '{}')
    INTO diagnostics FROM jpgmq.cleanup
    WHERE overdue_since<=statement_timestamp()-interval '5 minutes' OR status='failing';
END
$$;

REVOKE EXECUTE ON PROCEDURE jpgmq.maintain, jpgmq.cleanup_report FROM PUBLIC;

-- Visible in database clients alongside the objects they describe.
COMMENT ON TABLE jpgmq.topics IS 'Topic definitions and cleanup state. Read topic_overview for settings and counts.';
COMMENT ON TABLE jpgmq.heads IS 'Next offset and current segment per partition. Updated atomically with each append.';
COMMENT ON TABLE jpgmq.floors IS 'Compaction and expiry boundaries per partition. Never advance these by hand.';
COMMENT ON TABLE jpgmq.groups IS 'Durable group names. A group can read several topics.';
COMMENT ON TABLE jpgmq.members IS 'Consumer incarnations, subscribed topics and lease deadlines.';
COMMENT ON TABLE jpgmq.assignments IS 'Saved next offsets and ownership generations. Use consumer_lag to inspect progress.';
COMMENT ON TABLE jpgmq.segments IS 'Segment closure times and exclusive ends. Includes the last emptied segment.';
COMMENT ON TABLE jpgmq.cleanup_clock IS 'Database-wide automatic cleanup schedule and reporting times.';
COMMENT ON VIEW jpgmq.topic_overview IS 'One row per topic. Ignored settings are null. Messages count retained records.';
COMMENT ON VIEW jpgmq.partitions IS 'Retention floor, exclusive head and retained record count per partition.';
COMMENT ON VIEW jpgmq.consumer_lag IS 'Saved position, ownership and distance in offsets. Distance includes compacted gaps.';
COMMENT ON VIEW jpgmq.compaction IS 'Retained keys including markers, pending offsets and fold errors per compacted partition.';
COMMENT ON VIEW jpgmq.cleanup IS 'Due work, blockers and errors per topic. Check overdue_since and last_attempt.';
COMMENT ON FUNCTION jpgmq.message_at(text, integer, bigint) IS 'Retained message at a partition offset, or no row.';
COMMENT ON FUNCTION jpgmq.messages_for_key(text, bytea, integer) IS 'Retained history for a binary key. Omit partition to search all.';
COMMENT ON FUNCTION jpgmq.messages_for_key(text, text, integer) IS 'Retained history for a text key. Omit partition to search all.';
COMMENT ON FUNCTION jpgmq.latest_value(text, bytea) IS 'Newest retained record per partition for a binary key. Can be a delete marker.';
COMMENT ON FUNCTION jpgmq.latest_value(text, text) IS 'Newest retained record per partition for a text key. Can be a delete marker.';
COMMENT ON FUNCTION jpgmq.latest_messages(text, integer, integer) IS 'Newest retained messages up to the requested count.';
COMMENT ON FUNCTION jpgmq.offsets_for_times(text, timestamptz, integer) IS 'Search by database append time. Null offset if there is no match.';
COMMENT ON FUNCTION jpgmq.messages_since(text, timestamptz, integer, integer) IS 'Read from the matching append time up to the requested count.';
