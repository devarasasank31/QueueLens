package com.queuelens.queue;

import com.queuelens.message.MessageState;
import java.util.Map;
import java.util.UUID;

/**
 * Point-in-time statistics for one queue, derived from live tables
 * ({@code message_record}, {@code dead_letter_record}, {@code consumer_instance})
 * — never from cached counters.
 *
 * @param backlogDepth messages that still need processing
 *                     (published/queued/processing/failed/retry-pending/requeued)
 * @param deadLetterParked dead-letter records currently parked (not replayed or dismissed)
 * @param ackedLastMinute acknowledgements observed in the last 60 seconds
 * @param oldestPendingAgeMs age of the oldest not-yet-finished message, or null when empty
 */
public record QueueStatsResponse(
        UUID queueId,
        String name,
        QueueStatus status,
        long totalMessages,
        Map<MessageState, Long> messagesByState,
        long backlogDepth,
        long deadLetterParked,
        long consumersTotal,
        long consumersRunning,
        long ackedLastMinute,
        Long oldestPendingAgeMs
) {
}
