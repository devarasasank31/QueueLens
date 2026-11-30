package com.queuelens.message;

import java.time.Instant;
import java.util.UUID;

/**
 * Read model for a stored message.
 */
public record MessageResponse(
        UUID id,
        UUID queueId,
        String brokerMessageId,
        String idempotencyKey,
        String payload,
        MessageState state,
        int attemptCount,
        Instant publishedAt,
        Instant queuedAt,
        Instant processingStartedAt,
        Instant acknowledgedAt,
        String lastError,
        UUID consumerId,
        Long lastProcessingMs
) {
    static MessageResponse from(MessageRecord message) {
        return new MessageResponse(
                message.getId(),
                message.getQueue().getId(),
                message.getBrokerMessageId(),
                message.getIdempotencyKey(),
                message.getPayload(),
                message.getState(),
                message.getAttemptCount(),
                message.getPublishedAt(),
                message.getQueuedAt(),
                message.getProcessingStartedAt(),
                message.getAcknowledgedAt(),
                message.getLastError(),
                message.getConsumerId(),
                message.getLastProcessingMs());
    }
}
