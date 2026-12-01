package com.queuelens.queue;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.OneToOne;
import jakarta.persistence.Table;

import org.hibernate.annotations.OnDelete;
import org.hibernate.annotations.OnDeleteAction;

import com.queuelens.common.BaseEntity;

/**
 * Retry policy attached one-to-one to a {@link QueueConfiguration}.
 * Kept as a separate table so policy validation and evolution stay isolated
 * from the queue definition. The primary key is inherited from
 * {@link BaseEntity}; the unique {@code queue_id} foreign key enforces the
 * one-to-one relationship.
 */
@Entity
@Table(name = "retry_policy")
public class RetryPolicy extends BaseEntity {

    @OneToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "queue_id", nullable = false, unique = true)
    // Mirrors ON DELETE CASCADE in V1 (flush-time cascade check, see
    // ConsumerInstance.queue).
    @OnDelete(action = OnDeleteAction.CASCADE)
    private QueueConfiguration queue;

    @Column(name = "max_attempts", nullable = false)
    private int maxAttempts;

    @Enumerated(EnumType.STRING)
    @Column(name = "backoff_strategy", nullable = false, length = 20)
    private BackoffStrategy backoffStrategy;

    @Column(name = "initial_backoff_ms", nullable = false)
    private long initialBackoffMs;

    @Column(name = "max_backoff_ms", nullable = false)
    private long maxBackoffMs;

    @Column(name = "multiplier", nullable = false)
    private double multiplier;

    @Column(name = "first_retry_at")
    private Instant firstRetryAt;

    protected RetryPolicy() {
        // for JPA
    }

    public RetryPolicy(QueueConfiguration queue, int maxAttempts, BackoffStrategy backoffStrategy,
                       long initialBackoffMs, long maxBackoffMs, double multiplier) {
        this.queue = queue;
        this.maxAttempts = maxAttempts;
        this.backoffStrategy = backoffStrategy;
        this.initialBackoffMs = initialBackoffMs;
        this.maxBackoffMs = maxBackoffMs;
        this.multiplier = multiplier;
    }

    /**
     * Delay before the given retry (1-based: attempt 1 = first retry after a
     * failure). Exponential growth is capped at {@code maxBackoffMs} and guards
     * against overflow for large attempt numbers.
     */
    public long backoffDelayFor(int attempt) {
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be >= 1");
        }
        if (backoffStrategy == BackoffStrategy.FIXED) {
            return Math.min(initialBackoffMs, maxBackoffMs);
        }
        double raw = initialBackoffMs * Math.pow(multiplier, attempt - 1);
        if (raw >= maxBackoffMs || Double.isInfinite(raw) || Double.isNaN(raw)) {
            return maxBackoffMs;
        }
        return (long) raw;
    }

    public UUID getQueueId() {
        return queue == null ? null : queue.getId();
    }

    public QueueConfiguration getQueue() {
        return queue;
    }

    public int getMaxAttempts() {
        return maxAttempts;
    }

    public void setMaxAttempts(int maxAttempts) {
        this.maxAttempts = maxAttempts;
    }

    public BackoffStrategy getBackoffStrategy() {
        return backoffStrategy;
    }

    public void setBackoffStrategy(BackoffStrategy backoffStrategy) {
        this.backoffStrategy = backoffStrategy;
    }

    public long getInitialBackoffMs() {
        return initialBackoffMs;
    }

    public void setInitialBackoffMs(long initialBackoffMs) {
        this.initialBackoffMs = initialBackoffMs;
    }

    public long getMaxBackoffMs() {
        return maxBackoffMs;
    }

    public void setMaxBackoffMs(long maxBackoffMs) {
        this.maxBackoffMs = maxBackoffMs;
    }

    public double getMultiplier() {
        return multiplier;
    }

    public void setMultiplier(double multiplier) {
        this.multiplier = multiplier;
    }

    public Instant getFirstRetryAt() {
        return firstRetryAt;
    }

    public void setFirstRetryAt(Instant firstRetryAt) {
        this.firstRetryAt = firstRetryAt;
    }
}
