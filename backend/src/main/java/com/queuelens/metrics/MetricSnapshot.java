package com.queuelens.metrics;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

import com.queuelens.common.BaseEntity;

/**
 * Periodic metric sample. Written by the scheduler at a fixed interval and
 * pruned after the configured retention window so the table stays bounded.
 *
 * <p>All values are measured from actual application activity (database state
 * and broker observation), never fabricated.</p>
 */
@Entity
@Table(
    name = "metric_snapshot",
    indexes = {
        @Index(name = "idx_metric_scope_time", columnList = "scope, scope_id, captured_at"),
        @Index(name = "idx_metric_captured", columnList = "captured_at")
    }
)
public class MetricSnapshot extends BaseEntity {

    public enum MetricScope {
        SYSTEM,
        QUEUE,
        CONSUMER
    }

    @Enumerated(EnumType.STRING)
    @Column(name = "scope", nullable = false, length = 20)
    private MetricScope scope;

    /** Queue or consumer id for scoped metrics; null for SYSTEM scope. */
    @Column(name = "scope_id")
    private UUID scopeId;

    @Column(name = "captured_at", nullable = false)
    private Instant capturedAt;

    @Column(name = "queue_depth", nullable = false)
    private long queueDepth;

    @Column(name = "published_total", nullable = false)
    private long publishedTotal;

    @Column(name = "processed_total", nullable = false)
    private long processedTotal;

    @Column(name = "failed_total", nullable = false)
    private long failedTotal;

    @Column(name = "dead_lettered_total", nullable = false)
    private long deadLetteredTotal;

    /** Messages per second over the sampling interval. */
    @Column(name = "throughput_per_sec", nullable = false)
    private double throughputPerSec;

    /** Average end-to-end latency in milliseconds over the interval. */
    @Column(name = "avg_latency_ms", nullable = false)
    private double avgLatencyMs;

    @Column(name = "active_consumers", nullable = false)
    private int activeConsumers;

    protected MetricSnapshot() {
        // for JPA
    }

    public MetricSnapshot(MetricScope scope, UUID scopeId, Instant capturedAt, long queueDepth,
                          long publishedTotal, long processedTotal, long failedTotal,
                          long deadLetteredTotal, double throughputPerSec, double avgLatencyMs,
                          int activeConsumers) {
        this.scope = scope;
        this.scopeId = scopeId;
        this.capturedAt = capturedAt;
        this.queueDepth = queueDepth;
        this.publishedTotal = publishedTotal;
        this.processedTotal = processedTotal;
        this.failedTotal = failedTotal;
        this.deadLetteredTotal = deadLetteredTotal;
        this.throughputPerSec = throughputPerSec;
        this.avgLatencyMs = avgLatencyMs;
        this.activeConsumers = activeConsumers;
    }

    public MetricScope getScope() {
        return scope;
    }

    public UUID getScopeId() {
        return scopeId;
    }

    public Instant getCapturedAt() {
        return capturedAt;
    }

    public long getQueueDepth() {
        return queueDepth;
    }

    public long getPublishedTotal() {
        return publishedTotal;
    }

    public long getProcessedTotal() {
        return processedTotal;
    }

    public long getFailedTotal() {
        return failedTotal;
    }

    public long getDeadLetteredTotal() {
        return deadLetteredTotal;
    }

    public double getThroughputPerSec() {
        return throughputPerSec;
    }

    public double getAvgLatencyMs() {
        return avgLatencyMs;
    }

    public int getActiveConsumers() {
        return activeConsumers;
    }
}
