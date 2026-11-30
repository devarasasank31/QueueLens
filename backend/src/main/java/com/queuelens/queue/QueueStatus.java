package com.queuelens.queue;

/**
 * Lifecycle states a queue can be in. PAUSED queues keep their configuration and
 * existing messages but refuse new publishes and stop consumers.
 */
public enum QueueStatus {
    ACTIVE,
    PAUSED,
    DELETED
}
