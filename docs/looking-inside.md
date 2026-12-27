# Looking inside

Use the [read-only role](production.md#a-read-only-role) on the primary.
Match topic names exactly. For [alerts](observability.md#the-whole-database)
query all groups together.

The message views and lookups return `partition`, `offset`,
`time`, `key`, `value`, `key_bytes`, `value_bytes` and `headers`. The text
columns are null if the bytes are not UTF-8 text or contain NUL, so check the byte
columns before treating a null as a deletion. Headers are a JSON array of name and value pairs in their
order, or null. A header value is a string, or an object such as
`{"hex":"00ff"}` if it is not text. `offset` is a reserved word, so quote it.

An unknown topic, a partition that does not exist and a negative number are
errors. An empty answer describes the current snapshot. A pending publish can still commit.

## Where is the message for this key?

```sql
SELECT * FROM jpgmq.messages_for_key('events', 'user-1');
SELECT * FROM jpgmq.messages_for_key('events', decode('00ff', 'hex'), 2);
SELECT * FROM jpgmq.latest_value('prices', 'apple');
```

`messages_for_key` returns every stored message with this key, from all
partitions or from the one you name. `latest_value` returns the newest one per
partition. On a compacted topic that can be a delete marker, whose
`value_bytes` is null.

Name the partition if known. Both compare full keys. With `keyLookup`
on they may scan the whole partition index. `latest_value` scans backwards
to the first match. With `keyLookup` off they must read payloads.
Single writes create more index entries than batches.

## What happened to this offset?

```sql
SELECT * FROM jpgmq.message_at('events', 2, 4711);
SELECT * FROM jpgmq.partitions WHERE topic = 'events' AND partition = 2;
```

`message_at` probes one partition index. For a missing row, compare offsets.
An offset at or above `head` is outside the current history. Below `first_offset`
it has expired. In between, only on a compacted topic, a newer message with
the same key replaced it, or it was a delete marker that has been removed.

## What came in last, or at three o'clock?

```sql
SELECT * FROM jpgmq.latest_messages('events', 20);
SELECT * FROM jpgmq.latest_messages('events', 20, 2);
SELECT * FROM jpgmq.messages_since('events', '2026-03-01 15:00+01', 100);
SELECT * FROM jpgmq.messages_since('events', now() - interval '5 minutes', 100, 2);
SELECT * FROM jpgmq.offsets_for_times('events', '2026-03-01 15:00+01');
```

`latest_messages` returns the newest messages first. `messages_since` finds the
first message at or after a time in each partition and reads on from there.
For a whole topic both order by time, then by partition and offset.
`offsets_for_times` returns only the place per partition, with a null offset if
nothing is that recent. A consumer has the same search as
[`offsetsForTimes`](consuming.md#starting-at-a-time).

Limit by count and partition. Time searches halve the offset range at each step.
The database timestamps messages at append, before commit. All messages in the same physical row share it.
A batch can span rows and partitions.

If the clock went back, a search can miss an earlier message at or
after the requested time. `messages_since` may also include older messages
after the first match. For full coverage start earlier by the maximum total
backward movement during the window.

## Who owns each partition?

```sql
SELECT topic, partition, member_id, next_member_id, position, first_offset, head,
       start_floor, distance, lease_until, caught_up
FROM jpgmq.consumer_lag WHERE group_name = 'billing' ORDER BY distance DESC;
```

`member_id` is the recorded owner, null if none. `lease_until` in the
past lets another reader take ownership. `next_member_id` names the
reader due to receive this partition in a planned transfer.
`position` is the saved next offset. `distance` counts offsets to the
next publication offset (`head`), even where compaction removed messages.
[Diagnose lag](troubleshooting.md#my-consumer-is-behind).

At the start of a [rebuild](rebuilding.md#what-ready-means), `start_floor`
records how far cleanup has compacted and `start_target` records the head.
If the target was 80 but cleanup has now reached 90, a saved position of
75 leaves `rebuild_distance` at 15. At position 90, `caught_up` becomes
true if cleanup has stayed there. A later append can still leave ordinary lag.
SQL cannot see unsaved deliveries or offsets the
reader passed locally without seeing a record.
Ignoring empty batches can leave a ready reader ahead of its saved position.

## How much is stored?

Compare [cleanup deadlines](troubleshooting.md#disk-use-or-a-table-keeps-growing)
with table sizes. The first query shows only overdue work and errors.
An empty result is normal. Remove the WHERE clause to see all topics.
Each segment is a table that holds one stretch of the log.
Rotation alerts count from the first append in the active segment.
Actual rotation can be earlier after a quiet period.
`pending` counts active segment offsets for `DELETE` or uncompacted
offsets otherwise.

```sql
SELECT topic, work, pending, overdue_since, status, looked_at, last_attempt,
       blocked_on, last_error, retry_at
FROM jpgmq.cleanup
WHERE overdue_since IS NOT NULL OR last_error IS NOT NULL
ORDER BY overdue_since;
```

```sql
SELECT topic, messages, cleanup_policy, retention, segments
FROM jpgmq.topic_overview ORDER BY messages DESC;

SELECT topic, partition, live_keys, pending, fold_error
FROM jpgmq.compaction ORDER BY pending DESC;
```

```sql
SELECT * FROM jpgmq.compaction WHERE topic = 'prices';
```

Below `compacted_to`, cleanup has combined older values by key.
Below `forgotten_to` it may already have removed delete markers.
`first_offset` in `partitions` is the earliest offset age retention
still allows. `live_keys` includes markers. Add `pending` for records
still in the log.

Match `jpgmq.log_3` or `log_3_0` to the topic with ID 3 in the next
query. The size includes all segment tables, latest values and indexes.
Check dead rows and vacuum on the latest table. Every replacement updates an indexed offset.

```sql
SELECT t.id, t.name, pg_size_pretty(sum(pg_total_relation_size(p.relid))) AS size
FROM jpgmq.topics t CROSS JOIN LATERAL (
    SELECT relid FROM pg_partition_tree(format('jpgmq.log_%s', t.id)::regclass)
    UNION ALL SELECT to_regclass(format('jpgmq.latest_%s', t.id))
) p
GROUP BY t.id, t.name ORDER BY sum(pg_total_relation_size(p.relid)) DESC;
```

```sql
SELECT t.name, s.relname, s.n_live_tup, s.n_dead_tup, s.last_autovacuum,
       pg_size_pretty(pg_total_relation_size(s.relid)) AS total_size
FROM jpgmq.topics t
JOIN pg_stat_user_tables s ON s.schemaname = 'jpgmq' AND s.relname = 'latest_' || t.id
WHERE t.name = 'prices';
```

## The views

| View | One row per | Shows |
|---|---|---|
| `topic_overview` | topic | settings and stored messages |
| `partitions` | partition | first retained offset, head and stored messages |
| `consumer_lag` | group and partition | position, owner and distance |
| `cleanup` | topic | what cleanup has to do and what stops it |
| `compaction` | compacted partition | progress and errors of compaction |
| `messages_<topic>` | message | everything stored in this topic |

All but the last read only the small tables that describe the topics. Their
numbers are exact as of the statement. Settings that a policy ignores are null.

`messages_<topic>` is for ad hoc questions such as a search in the values. It
reads the whole topic unless you restrict `partition`. Quote its name if it
has capitals or punctuation. Names over 63 bytes are shortened and end with a
dollar sign and the topic id.

## What a lookup can miss

Use READ COMMITTED on the primary. Cleanup empties whole tables with TRUNCATE.
PostgreSQL does not hide that operation from older snapshots. The functions take that into account. In READ COMMITTED, the
default, they find stored messages even while cleanup moves them.
For a compacted topic they refuse REPEATABLE READ and SERIALIZABLE.

A direct query on `messages_<topic>` in READ COMMITTED has the same
guarantee. It can silently lack messages of a compacted topic

- in a REPEATABLE READ or SERIALIZABLE transaction, and
- in a function declared STABLE or IMMUTABLE.

Lock the log before the first query of such a transaction. That holds up
cleanup of this topic, so end it soon.

```sql
BEGIN ISOLATION LEVEL REPEATABLE READ;
LOCK TABLE jpgmq.log_3 IN ACCESS SHARE MODE; -- 3 is the topic_id in topic_overview
SELECT count(*) FROM jpgmq.messages_prices;
COMMIT;
```

A lookup holds the same lock for a moment. It waits while a table is being
emptied, and an open transaction that has used a lookup keeps the oldest table
from being emptied. Two lookups in a row can see different states.
