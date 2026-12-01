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

import com.queuelens.common.BaseEntity;
import com.queuelens.consumer.ConsumerInstance;
import com.queuelens.queue.QueueConfiguration;

/**
 * One delivery/processing attempt for a message. Written once per attempt so
 * the full failure history of a message is auditable.
 */
@Entity
@Table(
    name = "processing_attempt",
    indexes = {
        @Index(name = "idx_attempt_message", columnList = "message_id, attempt_no"),
        @Index(name = "idx_attempt_consumer", columnList = "consumer_id, started_at")
    }
)
public class ProcessingAttempt extends BaseEntity {

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "message_id", nullable = false)
    private MessageRecord message;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "consumer_id")
    private ConsumerInstance consumer;

    @Column(name = "attempt_no", nullable = false)
    private int attemptNo;

    @Column(name = "started_at", nullable = false)
    private Instant startedAt;

    @Column(name = "finished_at")
    private Instant finishedAt;

    /** Processing duration in milliseconds; null while in flight. */
    @Column(name = "duration_ms")
    private Long durationMs;

    @Enumerated(EnumType.STRING)
    @Column(name = "outcome", nullable = false, length = 20)
    private AttemptOutcome outcome;

    @Column(name = "error_detail", columnDefinition = "TEXT")
    private String errorDetail;

    protected ProcessingAttempt() {
        // for JPA
    }

    public ProcessingAttempt(MessageRecord message, ConsumerInstance consumer, int attemptNo, Instant startedAt) {
        this.message = message;
        this.consumer = consumer;
        this.attemptNo = attemptNo;
        this.startedAt = startedAt;
        this.outcome = AttemptOutcome.IN_FLIGHT;
    }

    public void complete(AttemptOutcome outcome, Instant finishedAt, Long durationMs, String errorDetail) {
        this.outcome = outcome;
        this.finishedAt = finishedAt;
        this.durationMs = durationMs;
        this.errorDetail = errorDetail;
    }

    public MessageRecord getMessage() {
        return message;
    }

    public ConsumerInstance getConsumer() {
        return consumer;
    }

    public int getAttemptNo() {
        return attemptNo;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getFinishedAt() {
        return finishedAt;
    }

    public Long getDurationMs() {
        return durationMs;
    }

    public AttemptOutcome getOutcome() {
        return outcome;
    }

    public String getErrorDetail() {
        return errorDetail;
    }

    public enum AttemptOutcome {
        IN_FLIGHT,
        SUCCESS,
        FAILURE,
        /** The consumer died (or the message was dead-lettered) mid-attempt. */
        INTERRUPTED
    }
}
