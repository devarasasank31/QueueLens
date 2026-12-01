-- Retry scheduling: a message parked RETRY_PENDING carries the earliest
-- instant it may be re-published (failure time + policy backoff). The
-- scheduler polls (state, next_retry_at) for due work, so the partial index
-- keeps that query cheap as history grows. Rows in any other state keep a
-- NULL here; the scheduler only selects RETRY_PENDING.
ALTER TABLE message_record ADD COLUMN next_retry_at TIMESTAMPTZ;

CREATE INDEX idx_message_state_next_retry ON message_record (state, next_retry_at);
