package com.queuelens.deadletter;

import java.time.Instant;
import java.util.UUID;

/**
 * Dead-letter listing item: the failure snapshot plus the record's progress
 * through the operator workflow (parked, replayed, dismissed).
 */
public record DeadLetterResponse(
        UUID id,
        String brokerMessageId,
        String payload,
        String failureReason,
        int retryCount,
        Instant failedAt,
        DeadLetterState state,
        int replayCount,
        Instant lastReplayedAt,
        UUID sourceMessageId
) {
    public static DeadLetterResponse from(DeadLetterRecord record) {
        return new DeadLetterResponse(
                record.getId(),
                record.getBrokerMessageId(),
                record.getPayload(),
                record.getFailureReason(),
                record.getRetryCount(),
                record.getFailedAt(),
                record.getState(),
                record.getReplayCount(),
                record.getLastReplayedAt(),
                record.getSourceMessageId());
    }
}
