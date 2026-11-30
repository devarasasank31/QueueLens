package com.queuelens.queue;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Size;

/**
 * Payload for updating a queue configuration. Only non-null fields are
 * applied; null means "leave unchanged".
 */
public record QueueUpdateRequest(
        @Size(max = 500)
        String description,

        @Min(1)
        @Max(10_000)
        Integer prefetchCount,

        @Min(1)
        @Max(100)
        Integer consumerConcurrency,

        @Min(0)
        @Max(600_000)
        Long processingDelayMs,

        @Min(0)
        @Max(604_800_000)
        Long messageTtlMs,

        @Min(1)
        @Max(10_000_000)
        Integer maxCapacity,

        Boolean deadLetterEnabled
) {
}
