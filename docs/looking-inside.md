# Looking inside

Everything here is plain SQL for psql or any other client. Use the
[read-only role](production.md#a-read-only-role). Topic names are ordinary
strings, matched exactly. For numbers over time and alerts see
[observability](observability.md).

Every message has the columns `partition`, `offset`,
`time`, `key`, `value`, `key_bytes`, `value_bytes` and `headers`. The text
columns are null if the bytes are not UTF-8 text or contain NUL, so the byte
columns decide. Headers are a JSON array of name and value pairs in their
order, or null. A header value is a string, or an object such as
`{"hex":"00ff"}` if it is not text. `offset` is a reserved word, so quote it.

An unknown topic, a partition that does not exist and a negative number are
errors. An empty answer means that no such message is stored.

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

Both compare the full key. With `keyLookup` on, the default, they read the
index of the whole partition, so their cost grows with the stored messages.
`latest_value` starts at the end and stops at the first hit, so it is quick for
a key that was written recently. In a partition without the key it reads the
whole index. With `keyLookup` off both read the messages themselves.
Name the partition if you know it.

## What happened to this offset?

```sql
SELECT * FROM jpgmq.message_at('events', 2, 4711);
SELECT * FROM jpgmq.partitions WHERE topic = 'events' AND partition = 2;
```

If the message is no longer stored there is no row. The partition explains
why. An offset at or above `head` is outside the current history. Below `first_offset`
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

A message gets its time from the database clock when it is appended, slightly
before its transaction commits. All messages in the same physical row share it.
A batch can span rows and partitions.

If that clock was set back, times do not rise with the offsets any more. Each
search then still finds a message at or after the time whose predecessor is
older, but there can be several such places, and an earlier one may be missed.
For complete coverage, start earlier by a bound on total backward clock
movement across the search window.
`messages_since` returns everything from the place it found, so a few of its
messages can be older than the time you gave.

## Why does this group stand still?

```sql
SELECT topic, partition, member_id, next_member_id, position, first_offset, head,
       start_floor, distance, lease_until, caught_up
FROM jpgmq.consumer_lag WHERE group_name = 'billing' ORDER BY distance DESC;
```

- On a compacted topic, `start_floor` records the compaction offset at assignment creation or the last seek to the beginning.
- A missing `member_id` means this partition has no recorded owner.
- A past `lease_until` permits takeover. Check polling, pool delays and heartbeats.
- `next_member_id` identifies a pending handover.
- A `position` below `first_offset` needs an [expiry decision](consuming.md#handling-failures).
- If the lease advances but the position stalls, check acknowledgements and
  rolled-back work. Use `message_at` to inspect the saved next offset.

`distance` counts offsets. On a compacted topic fewer messages may be left.
See [rebuilding](rebuilding.md) for the other columns.

## Why does the disk fill?

First check recorded cleanup deadlines and failures. Size-triggered work
can take a scan to become visible.

```sql
SELECT topic, work, overdue_since, status, blocked_on, last_error
FROM jpgmq.cleanup WHERE overdue_since IS NOT NULL OR last_error IS NOT NULL;
```

[Cleanup](cleanup.md#retention-and-monitoring) explains each status. If nothing
is overdue, compare what the topics keep with their settings.

```sql
SELECT topic, messages, cleanup_policy, retention, segments
FROM jpgmq.topic_overview ORDER BY messages DESC;

SELECT topic, partition, live_keys, pending, fold_error
FROM jpgmq.compaction ORDER BY pending DESC;
```

`messages` is exact. A time-based topic frees whole tables, so it keeps
messages somewhat [longer than its retention](cleanup.md#retention-and-monitoring).
A compacted topic keeps one message per key, `live_keys`, plus the `pending`
ones that are not compacted yet.

The size on disk is not in a view because PostgreSQL has to ask the file system
about every table. Sum the log leaves and latest table for each topic.

```sql
SELECT t.name, pg_size_pretty(sum(pg_total_relation_size(p.relid))) AS size
FROM jpgmq.topics t CROSS JOIN LATERAL (
    SELECT relid FROM pg_partition_tree(format('jpgmq.log_%s', t.id)::regclass)
    UNION ALL SELECT to_regclass(format('jpgmq.latest_%s', t.id))
) p
GROUP BY t.name ORDER BY sum(pg_total_relation_size(p.relid)) DESC;
```

If the topics are small, look for a replication slot or a long transaction
that holds back the write-ahead log or vacuum.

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

## What a lookup costs

`message_at` probes a single partition index. Limit recent reads by count
and partition. A time search halves the remaining offset range in each
partition. A key search may scan an entire partition index. Single-message
writes create more index entries than large batches for the same number
of records. Without key fingerprints the search must read the payloads.

## What a lookup can miss

Cleanup empties whole tables with TRUNCATE, which PostgreSQL does not hide from
older snapshots. The functions take that into account. In READ COMMITTED, the
default, they never report a stored message as absent, also while cleanup moves
it. For a compacted topic they refuse REPEATABLE READ and SERIALIZABLE.

The view `messages_<topic>` is as reliable if it stands directly in a statement
in READ COMMITTED. It can silently lack messages of a compacted topic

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
from being emptied. Two lookups in a row can see different states. Look on the
primary.
