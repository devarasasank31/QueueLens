-- Optimistic locking for queue configuration: concurrent lifecycle transitions
-- and edits must fail with a stale-version error instead of silently
-- overwriting each other. Existing rows start at version 0.
ALTER TABLE queue_configuration
    ADD COLUMN version BIGINT NOT NULL DEFAULT 0;
