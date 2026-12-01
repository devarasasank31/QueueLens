package com.queuelens.queue;

import java.time.Instant;
import java.util.UUID;

/**
 * View of a queue's retry policy.
 *
 * <p>{@code firstRetryAt} is when the queue's first message entered
 * {@code RETRY_PENDING}; it stays null until a failure actually schedules a
 * retry.</p>
 */
public record RetryPolicyResponse(
        UUID queueId,
        String queueName,
        int maxAttempts,
        BackoffStrategy backoffStrategy,
        long initialBackoffMs,
        long maxBackoffMs,
        double multiplier,
        Instant firstRetryAt) {

    static RetryPolicyResponse from(RetryPolicy policy) {
        QueueConfiguration queue = policy.getQueue();
        return new RetryPolicyResponse(queue.getId(), queue.getName(), policy.getMaxAttempts(),
                policy.getBackoffStrategy(), policy.getInitialBackoffMs(),
                policy.getMaxBackoffMs(), policy.getMultiplier(), policy.getFirstRetryAt());
    }
}
