package com.queuelens.message;

import java.util.List;
import java.util.UUID;

/**
 * Result of a batch publish. {@code messageIds} contains one id per unique
 * idempotency key in request order (pre-existing keys resolve to the
 * original message).
 */
public record MessageBatchPublishResponse(
        int created,
        int existing,
        List<UUID> messageIds
) {
}
