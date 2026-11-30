package com.queuelens.queue;

import java.time.Instant;
import java.util.UUID;

/**
 * Read model for queue configurations returned by the API.
 */
public record QueueResponse(
        UUID id,
        String name,
        String description,
        QueueStatus status,
        Integer maxCapacity,
        Long messageTtlMs,
        int prefetchCount,
        int consumerConcurrency,
        long processingDelayMs,
        boolean deadLetterEnabled,
        long version,
        Instant createdAt,
        Instant updatedAt
) {
    static QueueResponse from(QueueConfiguration queue) {
        return new QueueResponse(
                queue.getId(),
                queue.getName(),
                queue.getDescription(),
                queue.getStatus(),
                queue.getMaxCapacity(),
                queue.getMessageTtlMs(),
                queue.getPrefetchCount(),
                queue.getConsumerConcurrency(),
                queue.getProcessingDelayMs(),
                queue.isDeadLetterEnabled(),
                queue.getVersion(),
                queue.getCreatedAt(),
                queue.getUpdatedAt()
        );
    }
}
