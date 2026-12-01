package com.queuelens.queue;

import java.time.Instant;
import java.util.UUID;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.queuelens.exception.InvalidRequestException;
import com.queuelens.exception.NotFoundException;
import com.queuelens.history.AuditEvent;
import com.queuelens.history.AuditEventRepository;

/**
 * Retry policy configuration: read, create-or-update, and remove the policy
 * attached one-to-one to a queue. There is no implicit default — a queue
 * without a policy keeps failures in {@code FAILED} for manual inspection;
 * configuring a policy switches failures to the automatic
 * retry-then-dead-letter flow.
 *
 * <p>Every accepted mutation is audited
 * ({@code RETRY_POLICY_UPDATED}/{@code RETRY_POLICY_REMOVED}) with the
 * {@code X-Actor} operator.</p>
 */
@Service
public class RetryPolicyService {

    static final String TARGET_QUEUE = "QUEUE";

    private final QueueConfigurationRepository queueRepository;
    private final RetryPolicyRepository retryPolicyRepository;
    private final AuditEventRepository auditEventRepository;

    public RetryPolicyService(QueueConfigurationRepository queueRepository,
                              RetryPolicyRepository retryPolicyRepository,
                              AuditEventRepository auditEventRepository) {
        this.queueRepository = queueRepository;
        this.retryPolicyRepository = retryPolicyRepository;
        this.auditEventRepository = auditEventRepository;
    }

    /**
     * The queue's configured policy.
     *
     * @throws NotFoundException if the queue or its policy does not exist
     */
    @Transactional(readOnly = true)
    public RetryPolicyResponse get(UUID queueId) {
        QueueConfiguration queue = findQueue(queueId);
        RetryPolicy policy = retryPolicyRepository.findByQueue(queueId)
                .orElseThrow(() -> new NotFoundException(
                        "No retry policy is configured for queue '" + queue.getName() + "'"));
        return RetryPolicyResponse.from(policy);
    }

    /**
     * Creates the policy if the queue has none, otherwise replaces every
     * field of the existing one (one row per queue, always).
     *
     * @throws NotFoundException if the queue does not exist
     * @throws InvalidRequestException if the combination of values is
     *         inconsistent (max backoff below the initial backoff)
     */
    @Transactional
    public RetryPolicyResponse upsert(UUID queueId, RetryPolicyRequest request, String actor) {
        QueueConfiguration queue = findQueue(queueId);
        if (request.maxBackoffMs() < request.initialBackoffMs()) {
            throw new InvalidRequestException(
                    "maxBackoffMs (" + request.maxBackoffMs()
                            + ") must be >= initialBackoffMs (" + request.initialBackoffMs() + ")");
        }
        RetryPolicy policy = retryPolicyRepository.findByQueue(queueId).orElse(null);
        boolean created = policy == null;
        if (created) {
            policy = new RetryPolicy(queue, request.maxAttempts(), request.backoffStrategy(),
                    request.initialBackoffMs(), request.maxBackoffMs(), request.multiplier());
        } else {
            policy.setMaxAttempts(request.maxAttempts());
            policy.setBackoffStrategy(request.backoffStrategy());
            policy.setInitialBackoffMs(request.initialBackoffMs());
            policy.setMaxBackoffMs(request.maxBackoffMs());
            policy.setMultiplier(request.multiplier());
        }
        retryPolicyRepository.save(policy);
        auditEventRepository.save(new AuditEvent(
                AuditEvent.AuditAction.RETRY_POLICY_UPDATED, actor, TARGET_QUEUE, queueId,
                (created ? "Created" : "Updated") + " retry policy for queue '" + queue.getName()
                        + "' (maxAttempts=" + request.maxAttempts()
                        + ", strategy=" + request.backoffStrategy()
                        + ", initialBackoffMs=" + request.initialBackoffMs()
                        + ", maxBackoffMs=" + request.maxBackoffMs()
                        + ", multiplier=" + request.multiplier() + ")",
                Instant.now()));
        return RetryPolicyResponse.from(policy);
    }

    /**
     * Removes the policy; the queue returns to manual failure handling.
     *
     * @throws NotFoundException if the queue or its policy does not exist
     */
    @Transactional
    public void delete(UUID queueId, String actor) {
        QueueConfiguration queue = findQueue(queueId);
        RetryPolicy policy = retryPolicyRepository.findByQueue(queueId)
                .orElseThrow(() -> new NotFoundException(
                        "No retry policy is configured for queue '" + queue.getName() + "'"));
        // findQueue eagerly loaded queue.retryPolicy (cascade=ALL,
        // orphanRemoval=true), so the managed parent still references this
        // child. Removing the child while that reference stands is undone at
        // flush — the parent's cascade re-manages it and no DELETE is ever
        // issued. Detaching the inverse reference first lets the removal
        // (and the orphan removal) proceed.
        queue.setRetryPolicy(null);
        retryPolicyRepository.delete(policy);
        auditEventRepository.save(new AuditEvent(
                AuditEvent.AuditAction.RETRY_POLICY_REMOVED, actor, TARGET_QUEUE, queueId,
                "Removed retry policy for queue '" + queue.getName()
                        + "'; failures stay FAILED for manual inspection",
                Instant.now()));
    }

    private QueueConfiguration findQueue(UUID queueId) {
        return queueRepository.findById(queueId)
                .orElseThrow(() -> new NotFoundException("Queue " + queueId + " was not found"));
    }
}
