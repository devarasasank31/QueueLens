package com.queuelens.consumer;

import java.time.Instant;
import java.util.UUID;

import com.queuelens.queue.QueueConfiguration;

/**
 * View of a queue's consumer: the persisted {@link ConsumerInstance} snapshot
 * plus {@code running} — whether the runtime is actually consuming right now,
 * which is the authoritative answer (an instance row can only say
 * {@code RUNNING} while a container is attached).
 *
 * <p>Queues that never started a consumer report {@code running=false} with
 * the instance fields omitted (the non-null serialization policy drops
 * them).</p>
 */
public record ConsumerResponse(
        UUID queueId,
        String queueName,
        String name,
        boolean running,
        ConsumerState state,
        Integer concurrency,
        Integer prefetchCount,
        Long processingDelayMs,
        Instant startedAt,
        Instant stoppedAt) {

    static ConsumerResponse from(QueueConfiguration queue, ConsumerInstance instance,
                                 boolean running) {
        return new ConsumerResponse(queue.getId(), queue.getName(), instance.getName(), running,
                instance.getState(), instance.getConcurrency(), instance.getPrefetchCount(),
                instance.getProcessingDelayMs(), instance.getStartedAt(), instance.getStoppedAt());
    }

    static ConsumerResponse notStarted(QueueConfiguration queue) {
        return new ConsumerResponse(queue.getId(), queue.getName(), null, false,
                null, null, null, null, null, null);
    }
}
