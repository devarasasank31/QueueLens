package com.queuelens.message;

/**
 * Message lifecycle states.
 *
 * <p>Happy path: {@link #PUBLISHED} → {@link #QUEUED} → {@link #PROCESSING} →
 * {@link #ACKNOWLEDGED}.</p>
 *
 * <p>Failure path: {@link #PROCESSING} → {@link #RETRY_PENDING} →
 * {@link #PROCESSING} while a retry policy still has attempts left; without
 * a policy the row stops at {@link #FAILED} for manual inspection, and once
 * the policy's attempts are exhausted it passes through {@link #FAILED} to
 * {@link #DEAD_LETTERED}.</p>
 *
 * <p>{@link #REQUEUED} covers redelivery of an in-flight message whose consumer
 * died before acknowledging (at-least-once semantics), {@link #EXPIRED} covers
 * broker-side TTL expiry.</p>
 */
public enum MessageState {
    PUBLISHED,
    QUEUED,
    PROCESSING,
    ACKNOWLEDGED,
    FAILED,
    RETRY_PENDING,
    DEAD_LETTERED,
    REQUEUED,
    EXPIRED;

    /** States that still require work; everything else is finished. */
    public static final java.util.Set<MessageState> PENDING = java.util.Set.of(
            PUBLISHED, QUEUED, PROCESSING, FAILED, RETRY_PENDING, REQUEUED);

    /**
     * States a purge may remove: pending but not currently in flight, so a
     * consumer can never be holding a row that disappears underneath it.
     */
    public static final java.util.Set<MessageState> PURGEABLE = java.util.Set.of(
            PUBLISHED, QUEUED, FAILED, RETRY_PENDING, REQUEUED);
}
