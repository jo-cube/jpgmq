ALTER TABLE jpgmq.group_assignments
    ADD COLUMN bootstrap_target bigint CHECK (bootstrap_target >= 0),
    ADD COLUMN bootstrap_complete boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT group_assignments_bootstrap CHECK (
        (bootstrap_target IS NULL AND NOT bootstrap_complete) OR
        (bootstrap_target IS NOT NULL AND next_offset IS NOT NULL AND
            ((NOT bootstrap_complete AND next_offset <= bootstrap_target) OR
             (bootstrap_complete AND next_offset >= bootstrap_target)))
    );

-- An unfinished rebuild retains its closed prefix even when its members disconnect.
CREATE INDEX group_assignments_bootstrap ON jpgmq.group_assignments (topic_id, partition_id, bootstrap_target)
WHERE bootstrap_target IS NOT NULL AND NOT bootstrap_complete;
