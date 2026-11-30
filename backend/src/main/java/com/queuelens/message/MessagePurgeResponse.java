package com.queuelens.message;

/**
 * Result of purging a queue's backlog: how many message rows were removed.
 */
public record MessagePurgeResponse(int purged) {
}
