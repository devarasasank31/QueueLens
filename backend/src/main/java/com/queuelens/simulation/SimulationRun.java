package com.queuelens.simulation;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

import com.queuelens.common.BaseEntity;
import com.queuelens.queue.BackoffStrategy;

/**
 * A controlled experiment: workload parameters in, aggregated results out.
 *
 * <p>Simulation runs publish <em>real</em> messages to a dedicated broker queue
 * with injected failure rates, then record observed metrics. Results describe
 * this controlled scenario only and must never be presented as production
 * performance figures.</p>
 */
@Entity
@Table(
    name = "simulation_run",
    indexes = {
        @Index(name = "idx_simulation_status", columnList = "status"),
        @Index(name = "idx_simulation_started", columnList = "started_at")
    }
)
public class SimulationRun extends BaseEntity {

    @Column(name = "name", nullable = false, length = 160)
    private String name;

    @Column(name = "queue_name", nullable = false, length = 120)
    private String queueName;

    @Column(name = "message_count", nullable = false)
    private int messageCount;

    /** Target producer rate in messages per second. */
    @Column(name = "producer_rate_per_sec", nullable = false)
    private int producerRatePerSec;

    @Column(name = "consumer_count", nullable = false)
    private int consumerCount;

    @Column(name = "consumer_concurrency", nullable = false)
    private int consumerConcurrency;

    @Column(name = "processing_delay_ms", nullable = false)
    private long processingDelayMs;

    /** Percentage of messages that should fail (0–100). */
    @Column(name = "failure_percent", nullable = false)
    private double failurePercent;

    @Column(name = "max_retry_attempts", nullable = false)
    private int maxRetryAttempts;

    @Enumerated(EnumType.STRING)
    @Column(name = "backoff_strategy", nullable = false, length = 20)
    private BackoffStrategy backoffStrategy;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    private SimulationStatus status;

    @Column(name = "started_at")
    private Instant startedAt;

    @Column(name = "finished_at")
    private Instant finishedAt;

    /** JSON blob of aggregated results; populated on completion. */
    @Column(name = "results_json", columnDefinition = "TEXT")
    private String resultsJson;

    @Column(name = "error_detail", columnDefinition = "TEXT")
    private String errorDetail;

    /** Simulated scenario disclaimer echoed to API consumers. */
    @Column(name = "scenario_only", nullable = false)
    private boolean scenarioOnly = true;

    protected SimulationRun() {
        // for JPA
    }

    public SimulationRun(String name, String queueName, int messageCount, int producerRatePerSec,
                         int consumerCount, int consumerConcurrency, long processingDelayMs,
                         double failurePercent, int maxRetryAttempts, BackoffStrategy backoffStrategy) {
        this.name = name;
        this.queueName = queueName;
        this.messageCount = messageCount;
        this.producerRatePerSec = producerRatePerSec;
        this.consumerCount = consumerCount;
        this.consumerConcurrency = consumerConcurrency;
        this.processingDelayMs = processingDelayMs;
        this.failurePercent = failurePercent;
        this.maxRetryAttempts = maxRetryAttempts;
        this.backoffStrategy = backoffStrategy;
        this.status = SimulationStatus.PENDING;
    }

    public void markRunning(Instant at) {
        this.status = SimulationStatus.RUNNING;
        this.startedAt = at;
    }

    public void markCompleted(Instant at, String resultsJson) {
        this.status = SimulationStatus.COMPLETED;
        this.finishedAt = at;
        this.resultsJson = resultsJson;
    }

    public void markFailed(Instant at, String errorDetail) {
        this.status = SimulationStatus.FAILED;
        this.finishedAt = at;
        this.errorDetail = errorDetail;
    }

    public void markStopped(Instant at) {
        this.status = SimulationStatus.STOPPED;
        this.finishedAt = at;
    }

    public UUID id() {
        return getId();
    }

    public String getName() {
        return name;
    }

    public String getQueueName() {
        return queueName;
    }

    public int getMessageCount() {
        return messageCount;
    }

    public int getProducerRatePerSec() {
        return producerRatePerSec;
    }

    public int getConsumerCount() {
        return consumerCount;
    }

    public int getConsumerConcurrency() {
        return consumerConcurrency;
    }

    public long getProcessingDelayMs() {
        return processingDelayMs;
    }

    public double getFailurePercent() {
        return failurePercent;
    }

    public int getMaxRetryAttempts() {
        return maxRetryAttempts;
    }

    public BackoffStrategy getBackoffStrategy() {
        return backoffStrategy;
    }

    public SimulationStatus getStatus() {
        return status;
    }

    public Instant getStartedAt() {
        return startedAt;
    }

    public Instant getFinishedAt() {
        return finishedAt;
    }

    public String getResultsJson() {
        return resultsJson;
    }

    public String getErrorDetail() {
        return errorDetail;
    }

    public boolean isScenarioOnly() {
        return scenarioOnly;
    }
}
