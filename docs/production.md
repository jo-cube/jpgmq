# Running in production

## Database rights

Use a separate owner for `Jpgmq.initialize` and `createTopic`. Give the
runtime role CONNECT on this database and the following grants as owner.
Open topics with `Jpgmq.openTopic(connection, "events")`. Run the DO block
again in the creation transaction for later topics. It grants parent
access for publish and consume, and leaf TRUNCATE for cleanup. Omit
cleanup rights if another trusted process runs maintenance. Only grant
that role to trusted applications. It can truncate live data directly.

The role needs UPDATE on one groups column to lock the group. Identity
columns need no explicit sequence grants. The inspection views are optional
and excluded. Grant access to application tables used in effects separately.

```sql
GRANT USAGE ON SCHEMA jpgmq TO jpgmq_app;
GRANT EXECUTE ON FUNCTION jpgmq.check_publish(bigint, integer), jpgmq.maintain(bigint) TO jpgmq_app;
GRANT SELECT ON jpgmq.topics, jpgmq.heads TO jpgmq_app;
GRANT UPDATE(next_offset, segment, segment_start) ON jpgmq.heads TO jpgmq_app;
GRANT UPDATE(first_segment, write_segment, next_partition, opened_at, next_run,
    last_error, failures, blocked_on, blocked_since, attempts) ON jpgmq.topics TO jpgmq_app;
GRANT SELECT, INSERT, DELETE, UPDATE(closed_at) ON jpgmq.segments TO jpgmq_app;
GRANT SELECT, INSERT(name), UPDATE(name) ON jpgmq.groups TO jpgmq_app;
GRANT SELECT, INSERT, DELETE, UPDATE(lease_until, rebalance) ON jpgmq.members TO jpgmq_app;
GRANT SELECT, INSERT, UPDATE(member_id, generation, position) ON jpgmq.assignments TO jpgmq_app;

DO $$
DECLARE t record;
BEGIN
    FOR t IN SELECT id, slots FROM jpgmq.topics LOOP
        EXECUTE format('GRANT INSERT, SELECT ON jpgmq.log_%s TO jpgmq_app', t.id);
        FOR i IN 0..t.slots - 1 LOOP
            EXECUTE format('GRANT TRUNCATE ON jpgmq.log_%s_%s TO jpgmq_app', t.id, i);
        END LOOP;
    END LOOP;
END $$;
```
