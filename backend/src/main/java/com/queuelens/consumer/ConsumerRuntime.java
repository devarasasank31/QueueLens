package com.queuelens.consumer;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.AcknowledgeMode;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.listener.SimpleMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.api.ChannelAwareMessageListener;
import org.springframework.stereotype.Component;

import com.queuelens.broker.BrokerTopology;
import com.queuelens.exception.BrokerUnavailableException;
import com.queuelens.exception.ConflictException;
import com.queuelens.queue.QueueConfiguration;
import com.queuelens.queue.QueueStatus;

import jakarta.annotation.PreDestroy;

/**
 * Owns the RabbitMQ listener containers attached to QueueLens queues.
 *
 * <p>Starting a queue's consumer registers (or reuses) a
 * {@link ConsumerInstance} row — the auditable record of what was started,
 * with the configuration snapshot it started with — and launches a
 * {@link SimpleMessageListenerContainer} against the queue's work queue with
 * manual acknowledgements, the queue's concurrency and prefetch, and
 * requeue-on-rejection disabled so unexpected failures dead-letter instead
 * of looping.</p>
 *
 * <p>Only {@link QueueStatus#ACTIVE} queues may be started; stopping is
 * graceful (in-flight deliveries finish before the container reports
 * stopped). Containers are keyed by queue id, so start/stop are idempotent.</p>
 */
@Component
public class ConsumerRuntime {

    private static final Logger log = LoggerFactory.getLogger(ConsumerRuntime.class);

    /** Consumer row name used for the queue's primary consumer group. */
    static final String DEFAULT_CONSUMER_NAME = "default";

    private final ConnectionFactory connectionFactory;
    private final ConsumerMessageHandler handler;
    private final ConsumerInstanceRepository consumerInstanceRepository;
    private final Map<UUID, ManagedConsumer> consumers = new ConcurrentHashMap<>();

    public ConsumerRuntime(ConnectionFactory connectionFactory,
                           ConsumerMessageHandler handler,
                           ConsumerInstanceRepository consumerInstanceRepository) {
        this.connectionFactory = connectionFactory;
        this.handler = handler;
        this.consumerInstanceRepository = consumerInstanceRepository;
    }

    /**
     * Starts the consumer for {@code queue}.
     *
     * @return the running {@link ConsumerInstance} row
     * @throws ConflictException if the queue is not ACTIVE
     * @throws BrokerUnavailableException if the container cannot be launched
     */
    public synchronized ConsumerInstance start(QueueConfiguration queue) {
        if (queue.getStatus() != QueueStatus.ACTIVE) {
            throw new ConflictException("Cannot start consumer for queue '" + queue.getName()
                    + "' in status " + queue.getStatus());
        }
        ManagedConsumer existing = consumers.get(queue.getId());
        if (existing != null) {
            return existing.instance();
        }

        ConsumerInstance instance = consumerInstanceRepository
                .findByQueueIdAndName(queue.getId(), DEFAULT_CONSUMER_NAME)
                .orElseGet(() -> consumerInstanceRepository.save(new ConsumerInstance(
                        queue, DEFAULT_CONSUMER_NAME, queue.getConsumerConcurrency(),
                        queue.getPrefetchCount(), queue.getProcessingDelayMs())));
        // Re-snapshot the latest configuration on every start.
        instance.setConcurrency(queue.getConsumerConcurrency());
        instance.setPrefetchCount(queue.getPrefetchCount());
        instance.setProcessingDelayMs(queue.getProcessingDelayMs());
        instance.markRunning(Instant.now());
        consumerInstanceRepository.save(instance);

        SimpleMessageListenerContainer container =
                new SimpleMessageListenerContainer(connectionFactory);
        container.setQueueNames(BrokerTopology.workQueueName(queue.getName()));
        container.setConcurrency(String.valueOf(queue.getConsumerConcurrency()));
        container.setPrefetchCount(queue.getPrefetchCount());
        container.setAcknowledgeMode(AcknowledgeMode.MANUAL);
        container.setDefaultRequeueRejected(false);
        container.setMissingQueuesFatal(false);
        UUID queueId = queue.getId();
        container.setMessageListener((ChannelAwareMessageListener) (message, channel) ->
                handler.handle(queueId, instance, message, channel));
        try {
            container.afterPropertiesSet();
            container.start();
        } catch (RuntimeException ex) {
            instance.markStopped(Instant.now());
            consumerInstanceRepository.save(instance);
            throw new BrokerUnavailableException(
                    "Could not start consumer for queue '" + queue.getName() + "': "
                            + ex.getMessage(), ex);
        }
        consumers.put(queue.getId(), new ManagedConsumer(instance, container));
        log.info("Consumer '{}' started for queue '{}' (concurrency={}, prefetch={})",
                DEFAULT_CONSUMER_NAME, queue.getName(), queue.getConsumerConcurrency(),
                queue.getPrefetchCount());
        return instance;
    }

    /**
     * Gracefully stops the consumer for {@code queueId} (in-flight deliveries
     * complete first) and marks its {@link ConsumerInstance} stopped. Does
     * nothing when no consumer is running.
     */
    public synchronized void stop(UUID queueId) {
        ManagedConsumer managed = consumers.remove(queueId);
        if (managed == null) {
            return;
        }
        managed.container().stop();
        ConsumerInstance instance = managed.instance();
        instance.markStopped(Instant.now());
        consumerInstanceRepository.save(instance);
        log.info("Consumer '{}' stopped for queue {}", DEFAULT_CONSUMER_NAME, queueId);
    }

    /** Stops every running consumer; used on shutdown and between tests. */
    public synchronized void stopAll() {
        for (UUID queueId : List.copyOf(consumers.keySet())) {
            stop(queueId);
        }
    }

    public boolean isRunning(UUID queueId) {
        return consumers.containsKey(queueId);
    }

    @PreDestroy
    public void shutdown() {
        stopAll();
    }

    private record ManagedConsumer(ConsumerInstance instance,
                                   SimpleMessageListenerContainer container) {
    }
}
