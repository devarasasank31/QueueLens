package com.queuelens.queue;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/**
 * Payload for creating a queue configuration. Optional fields fall back to
 * the defaults documented on each record component.
 */
public record QueueCreateRequest(
        @NotBlank
        @Size(max = 120)
        @Pattern(regexp = "[a-z0-9][a-z0-9._-]*",
                message = "must be lowercase letters, digits, '.', '_' or '-' and start with a letter or digit")
        String name,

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
