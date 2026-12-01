package com.queuelens.deadletter;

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
 * A message that exhausted its retries (or was rejected without retry) and was
 * routed to the dead-letter queue. Carries a snapshot of the failure context
 * so inspection works even after broker-side cleanup.
 */
@Entity
@Table(
    name = "dead_letter_record",
    uniqueConstraints = {
        @UniqueConstraint(name = "uk_deadletter_broker_id", columnNames = "broker_message_id")
    },
    indexes = {
        @Index(name = "idx_deadletter_queue_state", columnList = "queue_id, state"),
        @Index(name = "idx_deadletter_failed_at", columnList = "failed_at")
    }
)
public class DeadLetterRecord extends BaseEntity {

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "queue_id", nullable = false)
    // Mirrors ON DELETE CASCADE in V1 (flush-time cascade check, see
    // ConsumerInstance.queue).
    @OnDelete(action = OnDeleteAction.CASCADE)
    private QueueConfiguration queue;

    @Column(name = "broker_message_id", nullable = false, length = 36)
    private String brokerMessageId;

    @Column(name = "payload", nullable = false, columnDefinition = "TEXT")
    private String payload;

    @Column(name = "failure_reason", nullable = false, columnDefinition = "TEXT")
    private String failureReason;

    @Column(name = "retry_count", nullable = false)
    private int retryCount;

    @Column(name = "failed_at", nullable = false)
    private Instant failedAt;

    @Enumerated(EnumType.STRING)
    @Column(name = "state", nullable = false, length = 20)
    private DeadLetterState state;

    @Column(name = "replay_count", nullable = false)
    private int replayCount;

    @Column(name = "last_replayed_at")
    private Instant lastReplayedAt;

    /** Link back to the original message record when it still exists. */
    @Column(name = "source_message_id")
    private UUID sourceMessageId;

    protected DeadLetterRecord() {
        // for JPA
    }

    public DeadLetterRecord(QueueConfiguration queue, String brokerMessageId, String payload,
                            String failureReason, int retryCount, Instant failedAt, UUID sourceMessageId) {
        this.queue = queue;
        this.brokerMessageId = brokerMessageId;
        this.payload = payload;
        this.failureReason = failureReason;
        this.retryCount = retryCount;
        this.failedAt = failedAt;
        this.state = DeadLetterState.PARKED;
        this.sourceMessageId = sourceMessageId;
    }

    public void markReplayed(Instant at) {
        this.state = DeadLetterState.REPLAYED;
        this.replayCount++;
        this.lastReplayedAt = at;
    }

    public void markDismissed() {
        this.state = DeadLetterState.DISMISSED;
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

    public String getPayload() {
        return payload;
    }

    public String getFailureReason() {
        return failureReason;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public Instant getFailedAt() {
        return failedAt;
    }

    public DeadLetterState getState() {
        return state;
    }

    public int getReplayCount() {
        return replayCount;
    }

    public Instant getLastReplayedAt() {
        return lastReplayedAt;
    }

    public UUID getSourceMessageId() {
        return sourceMessageId;
    }
}
