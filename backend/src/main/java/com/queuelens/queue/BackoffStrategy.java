package com.queuelens.queue;

/**
 * Backoff strategies available for retry scheduling.
 */
public enum BackoffStrategy {
    /** Constant delay between attempts. */
    FIXED,
    /** Delay grows geometrically: initial * multiplier^(attempt-1), capped. */
    EXPONENTIAL
}
