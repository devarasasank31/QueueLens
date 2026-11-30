package com.queuelens.deadletter;

/**
 * State of a dead-letter record.
 */
public enum DeadLetterState {
    /** Failed and parked in the DLQ. */
    PARKED,
    /** Replayed back to the source queue at least once. */
    REPLAYED,
    /** Inspected and dismissed by an operator. */
    DISMISSED
}
