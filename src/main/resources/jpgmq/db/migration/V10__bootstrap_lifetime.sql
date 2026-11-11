ALTER TABLE jpgmq.group_assignments
    ADD COLUMN bootstrap_valid_until timestamptz,
    ADD CONSTRAINT group_assignments_bootstrap_validity CHECK (
        bootstrap_valid_until IS NULL OR
        (bootstrap_target IS NOT NULL AND NOT bootstrap_complete AND isfinite(bootstrap_valid_until))
    );

-- Existing unfinished prefixes have remained protected; grant a bounded upgrade interval.
UPDATE jpgmq.group_assignments SET bootstrap_valid_until = statement_timestamp() + interval '1 hour'
WHERE bootstrap_target IS NOT NULL AND NOT bootstrap_complete;

DROP INDEX jpgmq.group_assignments_bootstrap;
CREATE INDEX group_assignments_bootstrap ON jpgmq.group_assignments (topic_id, partition_id, bootstrap_target)
WHERE bootstrap_target IS NOT NULL AND NOT bootstrap_complete AND bootstrap_valid_until IS NOT NULL;
