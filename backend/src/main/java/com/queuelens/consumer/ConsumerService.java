package com.queuelens.consumer;

import java.time.Instant;
import java.util.UUID;

import org.springframework.stereotype.Service;

import com.queuelens.config.QueueLensProperties;
import com.queuelens.exception.NotFoundException;
import com.queuelens.history.AuditEvent;
import com.queuelens.history.AuditEventRepository;
import com.queuelens.queue.QueueConfiguration;
import com.queuelens.queue.QueueConfigurationRepository;

/**
 * Consumer lifecycle: the explicit start/stop/status operations exposed by
 * the API, plus the automatic wiring used by queue transitions and boot.
 *
 * <p>Every <i>actual</i> start or stop is recorded in the audit trail
 * ({@code CONSUMER_STARTED}/{@code CONSUMER_STOPPED}); idempotent calls never
 * duplicate audit entries. Automatic starts (queue create, resume/restore,
 * boot) happen only while {@code queuelens.consumers.auto-startup} is
 * enabled — the test profile disables them so tests drive consumption
 * explicitly. Stops are never gated: pausing, retiring, or deleting a queue
 * always detaches its consumer.</p>
 */
@Service
public class ConsumerService {

    static final String TARGET_QUEUE = "QUEUE";

    private final ConsumerRuntime consumerRuntime;
    private final ConsumerInstanceRepository consumerInstanceRepository;
    private final QueueConfigurationRepository queueRepository;
    private final AuditEventRepository auditEventRepository;
    private final boolean autoStartup;

    public ConsumerService(ConsumerRuntime consumerRuntime,
                           ConsumerInstanceRepository consumerInstanceRepository,
                           QueueConfigurationRepository queueRepository,
                           AuditEventRepository auditEventRepository,
                           QueueLensProperties properties) {
        this.consumerRuntime = consumerRuntime;
        this.consumerInstanceRepository = consumerInstanceRepository;
        this.queueRepository = queueRepository;
        this.auditEventRepository = auditEventRepository;
        this.autoStartup = properties.consumers().autoStartup();
    }

    /** Whether QueueLens manages consumers automatically for ACTIVE queues. */
    public boolean isAutoStartup() {
        return autoStartup;
    }

    /**
     * Explicitly starts the queue's consumer.
     *
     * @throws NotFoundException if the queue does not exist
     * @throws com.queuelens.exception.ConflictException if the queue is not ACTIVE
     * @throws com.queuelens.exception.BrokerUnavailableException if the
     *         listener container cannot be launched
     */
    public ConsumerResponse start(UUID queueId, String actor) {
        return doStart(findOrThrow(queueId), actor);
    }

    /**
     * Automatic start used by queue create/resume/restore and boot. A no-op
     * while {@code queuelens.consumers.auto-startup} is disabled.
     */
    public void startIfEnabled(QueueConfiguration queue, String actor) {
        if (autoStartup) {
            doStart(queue, actor);
        }
    }

    /**
     * Explicitly stops the queue's consumer. Idempotent: stopping a queue
     * whose consumer never ran (or already stopped) succeeds without an
     * audit entry.
     */
    public ConsumerResponse stop(UUID queueId, String actor) {
        QueueConfiguration queue = findOrThrow(queueId);
        doStop(queue, actor, "operator request");
        return currentResponse(queue);
    }

    /**
     * Automatic stop used by pause/retire/delete. Never gated by the
     * auto-startup flag — a queue that stops accepting traffic must never
     * keep consuming it.
     */
    public void stopIfRunning(QueueConfiguration queue, String actor, String reason) {
        doStop(queue, actor, reason);
    }

    /** Live consumer status for one queue; never-started queues report {@code running=false}. */
    public ConsumerResponse status(UUID queueId) {
        return currentResponse(findOrThrow(queueId));
    }

    private ConsumerResponse doStart(QueueConfiguration queue, String actor) {
        boolean wasRunning = consumerRuntime.isRunning(queue.getId());
        ConsumerInstance instance = consumerRuntime.start(queue);
        if (!wasRunning) {
            auditEventRepository.save(new AuditEvent(
                    AuditEvent.AuditAction.CONSUMER_STARTED, actor, TARGET_QUEUE, queue.getId(),
                    "Consumer started for queue '" + queue.getName() + "' (concurrency="
                            + queue.getConsumerConcurrency() + ", prefetch="
                            + queue.getPrefetchCount() + ")", Instant.now()));
        }
        return ConsumerResponse.from(queue, instance, true);
    }

    private void doStop(QueueConfiguration queue, String actor, String reason) {
        if (!consumerRuntime.isRunning(queue.getId())) {
            return;
        }
        consumerRuntime.stop(queue.getId());
        auditEventRepository.save(new AuditEvent(
                AuditEvent.AuditAction.CONSUMER_STOPPED, actor, TARGET_QUEUE, queue.getId(),
                "Consumer stopped for queue '" + queue.getName() + "' (" + reason + ")",
                Instant.now()));
    }

    private ConsumerResponse currentResponse(QueueConfiguration queue) {
        return consumerInstanceRepository
                .findByQueueIdAndName(queue.getId(), ConsumerRuntime.DEFAULT_CONSUMER_NAME)
                .map(instance -> ConsumerResponse.from(queue, instance,
                        consumerRuntime.isRunning(queue.getId())))
                .orElseGet(() -> ConsumerResponse.notStarted(queue));
    }

    private QueueConfiguration findOrThrow(UUID id) {
        return queueRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Queue " + id + " was not found"));
    }
}
