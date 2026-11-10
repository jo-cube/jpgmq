-- Assignment identity survives membership changes; NULL means this partition has never initialized.
ALTER TABLE jpgmq.group_assignments
    ADD COLUMN next_offset bigint CHECK (next_offset >= 0);
