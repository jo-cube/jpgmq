-- Change bounded work metadata only; published bases and append logs are untouched.
ALTER TABLE jpgmq.compaction_state DROP CONSTRAINT compaction_state_check;
ALTER TABLE jpgmq.compaction_state ADD CONSTRAINT compaction_state_check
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
    );
