package com.queuelens.broker;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import org.springframework.amqp.AmqpException;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

import com.queuelens.exception.BrokerUnavailableException;
import com.queuelens.message.MessageRecord;
import com.queuelens.queue.QueueConfiguration;

/**
 * Hands a stored {@link MessageRecord} to RabbitMQ and waits for the
 * broker's publisher confirm before reporting success.
 *
 * <p>The send runs on a dedicated channel inside
 * {@link RabbitTemplate#execute}: the channel is switched to confirm mode,
 * the payload is published to the default exchange with the work-queue name
 * as routing key, and {@code waitForConfirms} blocks until the broker has
 * durably accepted the message (or the timeout elapses). Any failure —
 * connection loss, nack, or timeout — surfaces as
 * {@link BrokerUnavailableException} (HTTP 503) so the caller can leave the
 * record in {@code PUBLISHED} and replay it later; the record is only moved
 * to {@code QUEUED} once the confirm arrives.</p>
 */
@Component
public class BrokerPublisher {

    /** How long to wait for the broker to confirm a single publish. */
    static final long CONFIRM_TIMEOUT_MS = 5_000;

    private final RabbitTemplate rabbitTemplate;

    public BrokerPublisher(RabbitTemplate rabbitTemplate) {
        this.rabbitTemplate = rabbitTemplate;
    }

    /**
     * Publishes {@code record}'s payload to the queue's work queue and blocks
     * until the broker confirms it.
     *
     * @throws BrokerUnavailableException if the broker does not confirm the
     *         message in time or the connection fails; the caller keeps the
     *         record in {@code PUBLISHED} state for a later replay
     */
    public void publishConfirmed(QueueConfiguration queue, MessageRecord record) {
        String workQueue = queue.brokerQueueName();
        Map<String, Object> headers = new HashMap<>();
        headers.put("idempotency-key", record.getIdempotencyKey());
        headers.put("queuelens-queue", queue.getName());
        headers.put("attempt-count", record.getAttemptCount());

        try {
            Boolean confirmed = rabbitTemplate.execute(channel -> {
                channel.confirmSelect();
                channel.basicPublish("", workQueue, false,
                        properties(record, headers),
                        record.getPayload().getBytes(StandardCharsets.UTF_8));
                return channel.waitForConfirms(CONFIRM_TIMEOUT_MS);
            });
            if (!Boolean.TRUE.equals(confirmed)) {
                throw new BrokerUnavailableException(
                        "Broker did not confirm message " + record.getBrokerMessageId()
                                + " for queue '" + queue.getName() + "' within "
                                + CONFIRM_TIMEOUT_MS + " ms");
            }
        } catch (BrokerUnavailableException ex) {
            throw ex;
        } catch (AmqpException ex) {
            // Connection loss, nack, or confirm timeout — all converted by
            // RabbitTemplate into AmqpException subclasses.
            throw new BrokerUnavailableException(
                    "Could not publish message " + record.getBrokerMessageId()
                            + " to queue '" + queue.getName() + "': " + ex.getMessage(), ex);
        }
    }

    private com.rabbitmq.client.AMQP.BasicProperties properties(MessageRecord record,
                                                                Map<String, Object> headers) {
        return new com.rabbitmq.client.AMQP.BasicProperties.Builder()
                .messageId(record.getBrokerMessageId())
                .deliveryMode(2) // persistent
                .contentType("application/json")
                .headers(headers)
                .build();
    }
}
