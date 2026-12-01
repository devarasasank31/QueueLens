package com.queuelens.queue;

import com.queuelens.broker.BrokerTopology;
import com.queuelens.common.PageResponse;
import com.queuelens.consumer.ConsumerInstanceRepository;
import com.queuelens.consumer.ConsumerService;
import com.queuelens.consumer.ConsumerState;
import com.queuelens.deadletter.DeadLetterRecordRepository;
import com.queuelens.deadletter.DeadLetterState;
import com.queuelens.exception.ConflictException;
import com.queuelens.exception.InvalidRequestException;
import com.queuelens.exception.NotFoundException;
import com.queuelens.history.AuditEvent;
import com.queuelens.history.AuditEventRepository;
import com.queuelens.message.MessageRecordRepository;
import com.queuelens.message.MessageState;
import jakarta.validation.Valid;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.EnumMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Business logic for queue configuration CRUD operations and lifecycle
 * transitions.
 *
 * <p>All writes go through JPA optimistic locking ({@code QueueConfiguration.version}),
 * so concurrent operators get a 409 instead of silently overwriting each
 * other. Every mutation is recorded in the append-only audit trail.</p>
 */
@Service
public class QueueService {

    private static final String TARGET_QUEUE = "QUEUE";

    private final QueueConfigurationRepository queueRepository;
    private final MessageRecordRepository messageRecordRepository;
    private final AuditEventRepository auditEventRepository;
    private final DeadLetterRecordRepository deadLetterRecordRepository;
    private final ConsumerInstanceRepository consumerInstanceRepository;
    private final BrokerTopology brokerTopology;
    private final ConsumerService consumerService;

    public QueueService(QueueConfigurationRepository queueRepository,
                        MessageRecordRepository messageRecordRepository,
                        AuditEventRepository auditEventRepository,
                        DeadLetterRecordRepository deadLetterRecordRepository,
                        ConsumerInstanceRepository consumerInstanceRepository,
                        BrokerTopology brokerTopology,
                        ConsumerService consumerService) {
        this.queueRepository = queueRepository;
        this.messageRecordRepository = messageRecordRepository;
        this.auditEventRepository = auditEventRepository;
        this.deadLetterRecordRepository = deadLetterRecordRepository;
        this.consumerInstanceRepository = consumerInstanceRepository;
        this.brokerTopology = brokerTopology;
        this.consumerService = consumerService;
    }

    @Transactional
    public QueueResponse create(@Valid QueueCreateRequest request, String actor) {
        if (queueRepository.existsByName(request.name())) {
            throw new ConflictException("A queue named '" + request.name() + "' already exists");
        }
        QueueConfiguration queue = new QueueConfiguration(request.name(), request.description());
        queue.setStatus(QueueStatus.ACTIVE);
        if (request.prefetchCount() != null) {
            queue.setPrefetchCount(request.prefetchCount());
        }
        if (request.consumerConcurrency() != null) {
            queue.setConsumerConcurrency(request.consumerConcurrency());
        }
        if (request.processingDelayMs() != null) {
            queue.setProcessingDelayMs(request.processingDelayMs());
        }
        queue.setMessageTtlMs(request.messageTtlMs());
        queue.setMaxCapacity(request.maxCapacity());
        if (request.deadLetterEnabled() != null) {
            queue.setDeadLetterEnabled(request.deadLetterEnabled());
        }
        QueueConfiguration saved = persist(
                queue, AuditEvent.AuditAction.QUEUE_CREATED, actor, "Queue created");
        // Same transaction as the insert: if the broker is unreachable the
        // whole create rolls back with 503 instead of leaving a queue that
        // would silently swallow publishes (no work queue to route to).
        brokerTopology.declare(saved.getName());
        // Automatic consumer management (no-op while auto-startup is off).
        consumerService.startIfEnabled(saved, actor);
        return QueueResponse.from(saved);
    }

    @Transactional(readOnly = true)
    public QueueResponse get(UUID id) {
        return QueueResponse.from(findOrThrow(id));
    }

    @Transactional(readOnly = true)
    public PageResponse<QueueResponse> list(String search, String status, Pageable pageable) {
        Specification<QueueConfiguration> spec = Specification.where(null);
        if (search != null && !search.isBlank()) {
            String pattern = "%" + search.toLowerCase() + "%";
            spec = spec.and((root, query, cb) -> cb.or(
                    cb.like(cb.lower(root.get("name")), pattern),
                    cb.like(cb.lower(root.get("description")), pattern)));
        }
        if (status != null && !status.isBlank()) {
            QueueStatus parsed;
            try {
                parsed = QueueStatus.valueOf(status.toUpperCase());
            } catch (IllegalArgumentException ex) {
                throw new InvalidRequestException(
                        "Unknown status '" + status + "'; expected one of ACTIVE, PAUSED, DELETED");
            }
            spec = spec.and((root, query, cb) -> cb.equal(root.get("status"), parsed));
        }
        Page<QueueConfiguration> page = queueRepository.findAll(spec, pageable);
        return PageResponse.from(page.map(QueueResponse::from));
    }

    @Transactional
    public QueueResponse update(UUID id, @Valid QueueUpdateRequest request, String actor) {
        QueueConfiguration queue = findOrThrow(id);
        if (request.description() != null) {
            queue.setDescription(request.description());
        }
        if (request.prefetchCount() != null) {
            queue.setPrefetchCount(request.prefetchCount());
        }
        if (request.consumerConcurrency() != null) {
            queue.setConsumerConcurrency(request.consumerConcurrency());
        }
        if (request.processingDelayMs() != null) {
            queue.setProcessingDelayMs(request.processingDelayMs());
        }
        if (request.messageTtlMs() != null) {
            queue.setMessageTtlMs(request.messageTtlMs());
        }
        if (request.maxCapacity() != null) {
            queue.setMaxCapacity(request.maxCapacity());
        }
        if (request.deadLetterEnabled() != null) {
            queue.setDeadLetterEnabled(request.deadLetterEnabled());
        }
        return QueueResponse.from(
                persist(queue, AuditEvent.AuditAction.QUEUE_UPDATED, actor, "Queue configuration updated"));
    }

    /**
     * Stops processing on a queue: ACTIVE -&gt; PAUSED. Publishes and consumers
     * are expected to refuse a paused queue (enforced in the runtime phases).
     */
    @Transactional
    public QueueResponse pause(UUID id, String actor) {
        return transition(id, Set.of(QueueStatus.ACTIVE), QueueStatus.PAUSED,
                AuditEvent.AuditAction.QUEUE_PAUSED, "pause", actor);
    }

    /** Resumes a paused queue: PAUSED -&gt; ACTIVE. */
    @Transactional
    public QueueResponse resume(UUID id, String actor) {
        return transition(id, Set.of(QueueStatus.PAUSED), QueueStatus.ACTIVE,
                AuditEvent.AuditAction.QUEUE_RESUMED, "resume", actor);
    }

    /**
     * Soft-deletes a queue that still has backlog: ACTIVE|PAUSED -&gt; DELETED.
     * The row is kept (messages, audit) until the backlog drains and a hard
     * {@link #delete} removes it.
     */
    @Transactional
    public QueueResponse retire(UUID id, String actor) {
        return transition(id, Set.of(QueueStatus.ACTIVE, QueueStatus.PAUSED), QueueStatus.DELETED,
                AuditEvent.AuditAction.QUEUE_RETIRED, "retire", actor);
    }

    /** Recovers a soft-deleted queue: DELETED -&gt; ACTIVE. */
    @Transactional
    public QueueResponse restore(UUID id, String actor) {
        return transition(id, Set.of(QueueStatus.DELETED), QueueStatus.ACTIVE,
                AuditEvent.AuditAction.QUEUE_RESTORED, "restore", actor);
    }

    /**
     * Live statistics for one queue. All numbers are computed from the current
     * tables on every call — no cached or simulated values.
     */
    @Transactional(readOnly = true)
    public QueueStatsResponse getStats(UUID id) {
        QueueConfiguration queue = findOrThrow(id);

        Map<MessageState, Long> byState = new EnumMap<>(MessageState.class);
        for (MessageState state : MessageState.values()) {
            byState.put(state, 0L);
        }
        for (Object[] row : messageRecordRepository.countGroupedByState(id)) {
            byState.put((MessageState) row[0], (Long) row[1]);
        }

        long total = byState.values().stream().mapToLong(Long::longValue).sum();
        long backlog = MessageState.PENDING.stream().mapToLong(state -> byState.get(state)).sum();
        long ackedLastMinute = messageRecordRepository.countByQueueIdAndAcknowledgedAtAfter(
                id, Instant.now().minus(60, ChronoUnit.SECONDS));
        Instant oldestPending = messageRecordRepository.findOldestPublishedAtInStates(id, MessageState.PENDING);
        Long oldestPendingAgeMs = oldestPending == null
                ? null
                : Math.max(0, Instant.now().toEpochMilli() - oldestPending.toEpochMilli());

        return new QueueStatsResponse(
                id,
                queue.getName(),
                queue.getStatus(),
                total,
                byState,
                backlog,
                deadLetterRecordRepository.countByQueueIdAndState(id, DeadLetterState.PARKED),
                consumerInstanceRepository.countByQueueId(id),
                consumerInstanceRepository.countByQueueIdAndState(id, ConsumerState.RUNNING),
                ackedLastMinute,
                oldestPendingAgeMs);
    }

    /**
     * Physically removes a queue. Refused while messages still reference it so
     * the foreign key cannot turn into a 500.
     */
    @Transactional
    public void delete(UUID id, String actor) {
        QueueConfiguration queue = findOrThrow(id);
        if (messageRecordRepository.countByQueueId(id) > 0) {
            throw new ConflictException(
                    "Queue still contains messages; pause it and wait for the backlog to drain first");
        }
        // Detach the consumer first: a listener must not outlive the queue
        // row (or keep consuming from topology that is about to be removed).
        consumerService.stopIfRunning(queue, actor, "queue deleted");
        // Broker first: a 503 here keeps the row (and its audit) intact so the
        // removal can be retried instead of orphaning broker queues.
        brokerTopology.remove(queue.getName());
        auditEventRepository.save(new AuditEvent(
                AuditEvent.AuditAction.QUEUE_DELETED, actor, TARGET_QUEUE, id,
                "Queue '" + queue.getName() + "' physically deleted", Instant.now()));
        queueRepository.delete(queue);
    }

    private QueueResponse transition(UUID id, Set<QueueStatus> allowedFrom, QueueStatus target,
                                     AuditEvent.AuditAction action, String verb, String actor) {
        QueueConfiguration queue = findOrThrow(id);
        if (!allowedFrom.contains(queue.getStatus())) {
            throw new ConflictException("Cannot " + verb + " queue '" + queue.getName()
                    + "' in status " + queue.getStatus());
        }
        queue.setStatus(target);
        QueueConfiguration saved = persist(queue, action, actor, "Status -> " + target);
        if (target == QueueStatus.ACTIVE) {
            // Idempotent: re-declaring on resume/restore heals topology that
            // disappeared while the queue was not accepting traffic.
            brokerTopology.declare(saved.getName());
            // Automatic consumer management (no-op while auto-startup is off).
            consumerService.startIfEnabled(saved, actor);
        } else {
            // Never gated: a queue that stops accepting traffic must not keep
            // consuming it. No-op when no consumer is attached.
            consumerService.stopIfRunning(saved, actor, "queue " + verb + "d");
        }
        return QueueResponse.from(saved);
    }

    /**
     * Flushes the write inside the transaction so stale-version races surface
     * as {@link OptimisticLockingFailureException} here, where they can be
     * translated into a client-facing 409.
     */
    private QueueConfiguration persist(QueueConfiguration queue, AuditEvent.AuditAction action,
                                       String actor, String detail) {
        try {
            QueueConfiguration saved = queueRepository.saveAndFlush(queue);
            auditEventRepository.save(new AuditEvent(
                    action, actor, TARGET_QUEUE, saved.getId(), detail, Instant.now()));
            return saved;
        } catch (OptimisticLockingFailureException ex) {
            throw new ConflictException(
                    "Queue was modified concurrently by another operator; reload it and retry");
        }
    }

    private QueueConfiguration findOrThrow(UUID id) {
        return queueRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Queue " + id + " was not found"));
    }
}
