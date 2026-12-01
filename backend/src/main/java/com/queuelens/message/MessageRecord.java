package com.queuelens.message;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Index;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;

import org.hibernate.annotations.OnDelete;
import org.hibernate.annotations.OnDeleteAction;

import com.queuelens.common.BaseEntity;
import com.queuelens.queue.QueueConfiguration;

/**
 * Persistent record of a single message and its current lifecycle state.
 * One row per logical message; processing attempts live in
 * {@code ProcessingAttempt}.
 */
@Entity
@Table(
    name = "message_record",
    uniqueConstraints = {
        @UniqueConstraint(name = "uk_message_broker_id", columnNames = "broker_message_id"),
        @UniqueConstraint(name = "uk_message_idempotency", columnNames = {"queue_id", "idempotency_key"})
    },
    indexes = {
        @Index(name = "idx_message_queue_state", columnList = "queue_id, state"),
        @Index(name = "idx_message_published_at", columnList = "published_at"),
        @Index(name = "idx_message_state_published", columnList = "state, published_at"),
        @Index(name = "idx_message_state_next_retry", columnList = "state, next_retry_at")
    }
)
public class MessageRecord extends BaseEntity {

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "queue_id", nullable = false)
    // Mirrors ON DELETE CASCADE in V1 (flush-time cascade check, see
    // ConsumerInstance.queue).
    @OnDelete(action = OnDeleteAction.CASCADE)
    private QueueConfiguration queue;

    /** Stable identifier carried in the AMQP {@code message_id} property. */
    @Column(name = "broker_message_id", nullable = false, length = 36)
    private String brokerMessageId;

    /**
     * Idempotency key: unique per queue. Re-publishing with the same key is
     * treated as a duplicate and rejected.
     */
    @Column(name = "idempotency_key", nullable = false, length = 128)
    private String idempotencyKey;

    /** JSON payload as published; stored verbatim. */
    @Column(name = "payload", nullable = false, columnDefinition = "TEXT")
    private String payload;

    @Enumerated(EnumType.STRING)
    @Column(name = "state", nullable = false, length = 24)
    private MessageState state;

    @Column(name = "attempt_count", nullable = false)
    private int attemptCount;

    @Column(name = "published_at", nullable = false)
    private Instant publishedAt;

    @Column(name = "queued_at")
    private Instant queuedAt;

    @Column(name = "processing_started_at")
    private Instant processingStartedAt;

    @Column(name = "acknowledged_at")
    private Instant acknowledgedAt;

    @Column(name = "last_error", columnDefinition = "TEXT")
    private String lastError;

    @Column(name = "consumer_id")
    private UUID consumerId;

    /**
     * Earliest instant a {@link MessageState#RETRY_PENDING} row may be
     * re-published (failure time plus the policy's backoff). Null in every
     * other state; the scheduler selects due work on {@code (state,
     * next_retry_at)}.
     */
    @Column(name = "next_retry_at")
    private Instant nextRetryAt;

    /** Duration of the last processing attempt in milliseconds. */
    @Column(name = "last_processing_ms")
    private Long lastProcessingMs;

    protected MessageRecord() {
        // for JPA
    }

    public MessageRecord(QueueConfiguration queue, String brokerMessageId, String idempotencyKey,
                         String payload, Instant publishedAt) {
        this.queue = queue;
        this.brokerMessageId = brokerMessageId;
        this.idempotencyKey = idempotencyKey;
        this.payload = payload;
        this.state = MessageState.PUBLISHED;
        this.publishedAt = publishedAt;
    }

    public UUID id() {
        return getId();
    }

    public QueueConfiguration getQueue() {
        return queue;
    }

    public String getBrokerMessageId() {
        return brokerMessageId;
    }

    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    public String getPayload() {
        return payload;
    }

    public MessageState getState() {
        return state;
    }

    public void setState(MessageState state) {
        this.state = state;
    }

    public int getAttemptCount() {
        return attemptCount;
    }

    public void setAttemptCount(int attemptCount) {
        this.attemptCount = attemptCount;
    }

    public void incrementAttemptCount() {
        this.attemptCount++;
    }

    public Instant getPublishedAt() {
        return publishedAt;
    }

    public Instant getQueuedAt() {
        return queuedAt;
    }

    public void setQueuedAt(Instant queuedAt) {
        this.queuedAt = queuedAt;
    }

    public Instant getProcessingStartedAt() {
        return processingStartedAt;
    }

    public void setProcessingStartedAt(Instant processingStartedAt) {
        this.processingStartedAt = processingStartedAt;
    }

    public Instant getAcknowledgedAt() {
        return acknowledgedAt;
    }

    public void setAcknowledgedAt(Instant acknowledgedAt) {
        this.acknowledgedAt = acknowledgedAt;
    }

    public String getLastError() {
        return lastError;
    }

    public void setLastError(String lastError) {
        this.lastError = lastError;
    }

    public UUID getConsumerId() {
        return consumerId;
    }

    public void setConsumerId(UUID consumerId) {
        this.consumerId = consumerId;
    }

    public Long getLastProcessingMs() {
        return lastProcessingMs;
    }

    public void setLastProcessingMs(Long lastProcessingMs) {
        this.lastProcessingMs = lastProcessingMs;
    }

    public Instant getNextRetryAt() {
        return nextRetryAt;
    }

    public void setNextRetryAt(Instant nextRetryAt) {
        this.nextRetryAt = nextRetryAt;
    }

    /** End-to-end latency from publish to acknowledgement, if completed. */
    public Long endToEndLatencyMs() {
        if (acknowledgedAt == null || publishedAt == null) {
            return null;
        }
        return acknowledgedAt.toEpochMilli() - publishedAt.toEpochMilli();
    }
}
