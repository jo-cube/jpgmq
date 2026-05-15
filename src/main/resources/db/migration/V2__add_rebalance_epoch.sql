-- V2: Add rebalance_epoch to pgmq_consumer_groups
-- Tracks the global rebalance generation for epoch-polling by non-coordinator members.

ALTER TABLE pgmq_consumer_groups ADD COLUMN IF NOT EXISTS rebalance_epoch INT NOT NULL DEFAULT 0;
