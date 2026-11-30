package com.queuelens.queue;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.OneToOne;
import jakarta.persistence.PrimaryKeyJoinColumn;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import com.queuelens.common.BaseEntity;

/**
 * A queue definition: name, capacity, processing configuration, and status.
 * Runtime state (depth, throughput) is never stored here — it is derived from
 * {@code message_record} and broker inspection.
 */
@Entity
@Table(name = "queue_configuration")
public class QueueConfiguration extends BaseEntity {

    @Column(name = "name", nullable = false, unique = true, length = 120)
    private String name;

    @Column(name = "description", length = 500)
    private String description;

    /** Maximum retained messages; {@code null} means unbounded. */
    @Column(name = "max_capacity")
    private Integer maxCapacity;

    /** Broker-side message TTL in milliseconds; {@code null} means no TTL. */
    @Column(name = "message_ttl_ms")
    private Long messageTtlMs;

    @Column(name = "prefetch_count", nullable = false)
    private int prefetchCount = 10;

    @Column(name = "consumer_concurrency", nullable = false)
    private int consumerConcurrency = 1;

    /** Simulated per-message processing delay in milliseconds. */
    @Column(name = "processing_delay_ms", nullable = false)
    private long processingDelayMs = 0;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    private QueueStatus status = QueueStatus.ACTIVE;

    /**
     * Optimistic-lock counter bumped on every write. Concurrent writers that
     * loaded a stale copy fail instead of overwriting each other.
     */
    @Version
    @Column(name = "version", nullable = false)
    private long version;

    @Column(name = "dead_letter_enabled", nullable = false)
    private boolean deadLetterEnabled = true;

    @OneToOne(mappedBy = "queue", cascade = CascadeType.ALL, orphanRemoval = true, fetch = FetchType.EAGER)
    private RetryPolicy retryPolicy;

    protected QueueConfiguration() {
        // for JPA
    }

    public QueueConfiguration(String name, String description) {
        this.name = name;
        this.description = description;
    }

    public UUID id() {
        return getId();
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public Integer getMaxCapacity() {
        return maxCapacity;
    }

    public void setMaxCapacity(Integer maxCapacity) {
        this.maxCapacity = maxCapacity;
    }

    public Long getMessageTtlMs() {
        return messageTtlMs;
    }

    public void setMessageTtlMs(Long messageTtlMs) {
        this.messageTtlMs = messageTtlMs;
    }

    public int getPrefetchCount() {
        return prefetchCount;
    }

    public void setPrefetchCount(int prefetchCount) {
        this.prefetchCount = prefetchCount;
    }

    public int getConsumerConcurrency() {
        return consumerConcurrency;
    }

    public void setConsumerConcurrency(int consumerConcurrency) {
        this.consumerConcurrency = consumerConcurrency;
    }

    public long getProcessingDelayMs() {
        return processingDelayMs;
    }

    public void setProcessingDelayMs(long processingDelayMs) {
        this.processingDelayMs = processingDelayMs;
    }

    public QueueStatus getStatus() {
        return status;
    }

    public void setStatus(QueueStatus status) {
        this.status = status;
    }

    public long getVersion() {
        return version;
    }

    public boolean isActive() {
        return status == QueueStatus.ACTIVE;
    }

    public boolean isDeadLetterEnabled() {
        return deadLetterEnabled;
    }

    public void setDeadLetterEnabled(boolean deadLetterEnabled) {
        this.deadLetterEnabled = deadLetterEnabled;
    }

    public RetryPolicy getRetryPolicy() {
        return retryPolicy;
    }

    public void setRetryPolicy(RetryPolicy retryPolicy) {
        this.retryPolicy = retryPolicy;
    }

    /** Broker queue name derived from the queue name (stable, readable). */
    public String brokerQueueName() {
        return "ql." + name;
    }

    public String brokerDeadLetterQueueName() {
        return "ql.dlq." + name;
    }

    public Instant getCreatedAt() {
        return super.getCreatedAt();
    }
}
