-- V1: core schema for QueueLens.
-- All timestamps are stored in UTC (timestamptz). Exposed identifiers are UUIDs.

CREATE TABLE queue_configuration (
    id                   UUID PRIMARY KEY,
    name                 VARCHAR(120)  NOT NULL UNIQUE,
    description          VARCHAR(500),
    max_capacity         INTEGER,
    message_ttl_ms       BIGINT,
    prefetch_count       INTEGER       NOT NULL DEFAULT 10,
    consumer_concurrency INTEGER       NOT NULL DEFAULT 1,
    processing_delay_ms  BIGINT        NOT NULL DEFAULT 0,
    status               VARCHAR(20)   NOT NULL DEFAULT 'ACTIVE',
    dead_letter_enabled  BOOLEAN       NOT NULL DEFAULT TRUE,
    created_at           TIMESTAMPTZ   NOT NULL,
    updated_at           TIMESTAMPTZ   NOT NULL,
    CONSTRAINT chk_queue_status CHECK (status IN ('ACTIVE', 'PAUSED', 'DELETED')),
    CONSTRAINT chk_queue_capacity CHECK (max_capacity IS NULL OR max_capacity > 0),
    CONSTRAINT chk_queue_ttl CHECK (message_ttl_ms IS NULL OR message_ttl_ms > 0),
    CONSTRAINT chk_queue_prefetch CHECK (prefetch_count > 0),
    CONSTRAINT chk_queue_concurrency CHECK (consumer_concurrency > 0 AND consumer_concurrency <= 256),
    CONSTRAINT chk_queue_delay CHECK (processing_delay_ms >= 0)
);

CREATE TABLE retry_policy (
    id                UUID PRIMARY KEY,
    queue_id          UUID          NOT NULL UNIQUE
                        REFERENCES queue_configuration (id) ON DELETE CASCADE,
    max_attempts      INTEGER       NOT NULL DEFAULT 3,
    backoff_strategy  VARCHAR(20)   NOT NULL DEFAULT 'EXPONENTIAL',
    initial_backoff_ms BIGINT       NOT NULL DEFAULT 500,
    max_backoff_ms    BIGINT        NOT NULL DEFAULT 30000,
    multiplier        DOUBLE PRECISION NOT NULL DEFAULT 2.0,
    first_retry_at    TIMESTAMPTZ,
    created_at        TIMESTAMPTZ   NOT NULL,
    updated_at        TIMESTAMPTZ   NOT NULL,
    CONSTRAINT chk_retry_attempts CHECK (max_attempts >= 0 AND max_attempts <= 20),
    CONSTRAINT chk_retry_backoff CHECK (initial_backoff_ms > 0 AND max_backoff_ms >= initial_backoff_ms),
    CONSTRAINT chk_retry_multiplier CHECK (multiplier >= 1.0),
    CONSTRAINT chk_retry_strategy CHECK (backoff_strategy IN ('FIXED', 'EXPONENTIAL'))
);

CREATE TABLE message_record (
    id                   UUID PRIMARY KEY,
    queue_id             UUID          NOT NULL
                            REFERENCES queue_configuration (id) ON DELETE CASCADE,
    broker_message_id    VARCHAR(36)   NOT NULL UNIQUE,
    idempotency_key      VARCHAR(128)  NOT NULL,
    payload              TEXT          NOT NULL,
    state                VARCHAR(24)   NOT NULL,
    attempt_count        INTEGER       NOT NULL DEFAULT 0,
    published_at         TIMESTAMPTZ   NOT NULL,
    queued_at            TIMESTAMPTZ,
    processing_started_at TIMESTAMPTZ,
    acknowledged_at      TIMESTAMPTZ,
    last_error           TEXT,
    consumer_id          UUID,
    last_processing_ms   BIGINT,
    created_at           TIMESTAMPTZ   NOT NULL,
    updated_at           TIMESTAMPTZ   NOT NULL,
    CONSTRAINT uk_message_idempotency UNIQUE (queue_id, idempotency_key),
    CONSTRAINT chk_message_state CHECK (state IN
        ('PUBLISHED', 'QUEUED', 'PROCESSING', 'ACKNOWLEDGED', 'FAILED',
         'RETRY_PENDING', 'DEAD_LETTERED', 'REQUEUED', 'EXPIRED')),
    CONSTRAINT chk_message_attempts CHECK (attempt_count >= 0)
);

CREATE INDEX idx_message_queue_state ON message_record (queue_id, state);
CREATE INDEX idx_message_published_at ON message_record (published_at);
CREATE INDEX idx_message_state_published ON message_record (state, published_at);

CREATE TABLE consumer_instance (
    id                 UUID PRIMARY KEY,
    queue_id           UUID          NOT NULL
                          REFERENCES queue_configuration (id) ON DELETE CASCADE,
    name               VARCHAR(120)  NOT NULL,
    state              VARCHAR(20)   NOT NULL,
    concurrency        INTEGER       NOT NULL DEFAULT 1,
    prefetch_count     INTEGER       NOT NULL DEFAULT 10,
    processing_delay_ms BIGINT       NOT NULL DEFAULT 0,
    started_at         TIMESTAMPTZ,
    stopped_at         TIMESTAMPTZ,
    created_at         TIMESTAMPTZ   NOT NULL,
    updated_at         TIMESTAMPTZ   NOT NULL,
    CONSTRAINT uk_consumer_name UNIQUE (queue_id, name),
    CONSTRAINT chk_consumer_state CHECK (state IN ('RUNNING', 'STOPPING', 'STOPPED')),
    CONSTRAINT chk_consumer_concurrency CHECK (concurrency > 0 AND concurrency <= 256),
    CONSTRAINT chk_consumer_prefetch CHECK (prefetch_count > 0)
);

CREATE INDEX idx_consumer_queue_state ON consumer_instance (queue_id, state);

CREATE TABLE processing_attempt (
    id            UUID PRIMARY KEY,
    message_id    UUID          NOT NULL
                    REFERENCES message_record (id) ON DELETE CASCADE,
    consumer_id   UUID
                    REFERENCES consumer_instance (id) ON DELETE SET NULL,
    attempt_no    INTEGER       NOT NULL,
    started_at    TIMESTAMPTZ   NOT NULL,
    finished_at   TIMESTAMPTZ,
    duration_ms   BIGINT,
    outcome       VARCHAR(20)   NOT NULL,
    error_detail  TEXT,
    created_at    TIMESTAMPTZ   NOT NULL,
    updated_at    TIMESTAMPTZ   NOT NULL,
    CONSTRAINT chk_attempt_no CHECK (attempt_no >= 1),
    CONSTRAINT chk_attempt_outcome CHECK (outcome IN ('IN_FLIGHT', 'SUCCESS', 'FAILURE'))
);

CREATE INDEX idx_attempt_message ON processing_attempt (message_id, attempt_no);
CREATE INDEX idx_attempt_consumer ON processing_attempt (consumer_id, started_at);

CREATE TABLE dead_letter_record (
    id                 UUID PRIMARY KEY,
    queue_id           UUID          NOT NULL
                          REFERENCES queue_configuration (id) ON DELETE CASCADE,
    broker_message_id  VARCHAR(36)   NOT NULL UNIQUE,
    payload            TEXT          NOT NULL,
    failure_reason     TEXT          NOT NULL,
    retry_count        INTEGER       NOT NULL DEFAULT 0,
    failed_at          TIMESTAMPTZ   NOT NULL,
    state              VARCHAR(20)   NOT NULL DEFAULT 'PARKED',
    replay_count       INTEGER       NOT NULL DEFAULT 0,
    last_replayed_at   TIMESTAMPTZ,
    source_message_id  UUID,
    created_at         TIMESTAMPTZ   NOT NULL,
    updated_at         TIMESTAMPTZ   NOT NULL,
    CONSTRAINT chk_deadletter_state CHECK (state IN ('PARKED', 'REPLAYED', 'DISMISSED')),
    CONSTRAINT chk_deadletter_retry CHECK (retry_count >= 0),
    CONSTRAINT chk_deadletter_replay CHECK (replay_count >= 0)
);

CREATE INDEX idx_deadletter_queue_state ON dead_letter_record (queue_id, state);
CREATE INDEX idx_deadletter_failed_at ON dead_letter_record (failed_at);

CREATE TABLE simulation_run (
    id                    UUID PRIMARY KEY,
    name                  VARCHAR(160)  NOT NULL,
    queue_name            VARCHAR(120)  NOT NULL,
    message_count         INTEGER       NOT NULL,
    producer_rate_per_sec INTEGER       NOT NULL,
    consumer_count        INTEGER       NOT NULL,
    consumer_concurrency  INTEGER       NOT NULL,
    processing_delay_ms   BIGINT        NOT NULL,
    failure_percent       DOUBLE PRECISION NOT NULL,
    max_retry_attempts    INTEGER       NOT NULL,
    backoff_strategy      VARCHAR(20)   NOT NULL,
    status                VARCHAR(20)   NOT NULL,
    started_at            TIMESTAMPTZ,
    finished_at           TIMESTAMPTZ,
    results_json          TEXT,
    error_detail          TEXT,
    scenario_only         BOOLEAN       NOT NULL DEFAULT TRUE,
    created_at            TIMESTAMPTZ   NOT NULL,
    updated_at            TIMESTAMPTZ   NOT NULL,
    CONSTRAINT chk_simulation_status CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'STOPPED')),
    CONSTRAINT chk_simulation_counts CHECK (message_count > 0 AND producer_rate_per_sec > 0
        AND consumer_count > 0 AND consumer_concurrency > 0),
    CONSTRAINT chk_simulation_failure CHECK (failure_percent >= 0 AND failure_percent <= 100),
    CONSTRAINT chk_simulation_backoff CHECK (backoff_strategy IN ('FIXED', 'EXPONENTIAL'))
);

CREATE INDEX idx_simulation_status ON simulation_run (status);
CREATE INDEX idx_simulation_started ON simulation_run (started_at);

CREATE TABLE metric_snapshot (
    id                  UUID PRIMARY KEY,
    scope               VARCHAR(20)   NOT NULL,
    scope_id            UUID,
    captured_at         TIMESTAMPTZ   NOT NULL,
    queue_depth         BIGINT        NOT NULL DEFAULT 0,
    published_total     BIGINT        NOT NULL DEFAULT 0,
    processed_total     BIGINT        NOT NULL DEFAULT 0,
    failed_total        BIGINT        NOT NULL DEFAULT 0,
    dead_lettered_total BIGINT        NOT NULL DEFAULT 0,
    throughput_per_sec  DOUBLE PRECISION NOT NULL DEFAULT 0,
    avg_latency_ms      DOUBLE PRECISION NOT NULL DEFAULT 0,
    active_consumers    INTEGER       NOT NULL DEFAULT 0,
    created_at          TIMESTAMPTZ   NOT NULL,
    updated_at          TIMESTAMPTZ   NOT NULL,
    CONSTRAINT chk_metric_scope CHECK (scope IN ('SYSTEM', 'QUEUE', 'CONSUMER')),
    CONSTRAINT chk_metric_scope_id CHECK ((scope = 'SYSTEM' AND scope_id IS NULL)
        OR (scope <> 'SYSTEM' AND scope_id IS NOT NULL))
);

CREATE INDEX idx_metric_scope_time ON metric_snapshot (scope, scope_id, captured_at);
CREATE INDEX idx_metric_captured ON metric_snapshot (captured_at);

CREATE TABLE audit_event (
    id          UUID PRIMARY KEY,
    action      VARCHAR(40)   NOT NULL,
    actor       VARCHAR(120)  NOT NULL,
    target_type VARCHAR(60),
    target_id   UUID,
    detail      VARCHAR(500),
    occurred_at TIMESTAMPTZ   NOT NULL,
    created_at  TIMESTAMPTZ   NOT NULL,
    updated_at  TIMESTAMPTZ   NOT NULL
);

CREATE INDEX idx_audit_occurred ON audit_event (occurred_at);
CREATE INDEX idx_audit_target ON audit_event (target_type, target_id);
