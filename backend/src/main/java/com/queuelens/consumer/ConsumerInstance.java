package com.queuelens.consumer;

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
 * A registered consumer (or consumer group) attached to a queue. One row per
 * started consumer; throughput counters are aggregated from processing
 * attempts rather than stored here to avoid write contention.
 */
@Entity
@Table(
    name = "consumer_instance",
    uniqueConstraints = {
        @UniqueConstraint(name = "uk_consumer_name", columnNames = {"queue_id", "name"})
    },
    indexes = {
        @Index(name = "idx_consumer_queue_state", columnList = "queue_id, state")
    }
)
public class ConsumerInstance extends BaseEntity {

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "queue_id", nullable = false)
    // Mirrors ON DELETE CASCADE in V1: the row is removed with its queue, so
    // Hibernate must tolerate a managed instance referencing a queue that is
    // being deleted in the same transaction (flush-time cascade check).
    @OnDelete(action = OnDeleteAction.CASCADE)
    private QueueConfiguration queue;

    @Column(name = "name", nullable = false, length = 120)
    private String name;

    @Enumerated(EnumType.STRING)
    @Column(name = "state", nullable = false, length = 20)
    private ConsumerState state;

    @Column(name = "concurrency", nullable = false)
    private int concurrency;

    @Column(name = "prefetch_count", nullable = false)
    private int prefetchCount;

    @Column(name = "processing_delay_ms", nullable = false)
    private long processingDelayMs;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "stopped_at")
    private Instant stoppedAt;

    protected ConsumerInstance() {
        // for JPA
    }

    public ConsumerInstance(QueueConfiguration queue, String name, int concurrency,
                            int prefetchCount, long processingDelayMs) {
        this.queue = queue;
        this.name = name;
        this.state = ConsumerState.STOPPED;
        this.concurrency = concurrency;
        this.prefetchCount = prefetchCount;
        this.processingDelayMs = processingDelayMs;
    }

    public void markRunning(Instant at) {
        this.state = ConsumerState.RUNNING;
        this.startedAt = at;
        this.stoppedAt = null;
    }

    public void markStopped(Instant at) {
        this.state = ConsumerState.STOPPED;
        this.stoppedAt = at;
    }

    public void markStopping() {
        this.state = ConsumerState.STOPPING;
    }

    public UUID id() {
        return getId();
    }

    public QueueConfiguration getQueue() {
        return queue;
    }

    public String getName() {
        return name;
    }

    public ConsumerState getState() {
        return state;
    }

    public int getConcurrency() {
        return concurrency;
    }

    public void setConcurrency(int concurrency) {
        this.concurrency = concurrency;
    }

    public int getPrefetchCount() {
        return prefetchCount;
    }

    public void setPrefetchCount(int prefetchCount) {
        this.prefetchCount = prefetchCount;
    }

    public long getProcessingDelayMs() {
        return processingDelayMs;
    }

    public void setProcessingDelayMs(long processingDelayMs) {
        this.processingDelayMs = processingDelayMs;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getStoppedAt() {
        return stoppedAt;
    }
}
