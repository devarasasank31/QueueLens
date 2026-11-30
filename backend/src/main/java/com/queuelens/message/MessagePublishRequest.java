package com.queuelens.message;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/**
 * Payload for publishing one message. The idempotency key is unique per
 * queue: re-publishing with the same key returns the original message
 * instead of creating a duplicate.
 */
public record MessagePublishRequest(
        @NotBlank
        @Size(max = 128)
        String idempotencyKey,

        @NotBlank
        @Size(max = 65_536)
        String payload
) {
}
