package com.queuelens.broker;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import org.springframework.amqp.AmqpException;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

import com.queuelens.exception.BrokerUnavailableException;
import com.queuelens.message.MessageRecord;
import com.queuelens.queue.QueueConfiguration;
import com.rabbitmq.client.ReturnListener;

/**
 * Hands a stored {@link MessageRecord} to RabbitMQ and waits for the
 * broker's publisher confirm before reporting success.
 *
 * <p>The send runs on a dedicated channel inside
 * {@link RabbitTemplate#execute}: the channel is switched to confirm mode,
 * the payload is published to the default exchange with the work-queue name
 * as routing key and {@code mandatory} set, and {@code waitForConfirms}
 * blocks until the broker has durably accepted the message (or the timeout
 * elapses). A mandatory publish the broker cannot route comes back as a
 * return <em>before</em> its confirm, so an unroutable send (the work queue
 * disappeared) is detected the same way a connection failure is: it surfaces
 * as {@link BrokerUnavailableException} (HTTP 503) and the record stays in
 * {@code PUBLISHED} instead of silently moving to {@code QUEUED} while the
 * broker discards the payload. The record is only moved to {@code QUEUED}
 * once a routable, confirmed send is done.</p>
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
     *         message in time, the connection fails, or the work queue is
     *         gone and the broker routes the send nowhere; the caller keeps
     *         the record in {@code PUBLISHED} state for a later replay
     */
    public void publishConfirmed(QueueConfiguration queue, MessageRecord record) {
        String workQueue = queue.brokerQueueName();
        Map<String, Object> headers = new HashMap<>();
        headers.put("idempotency-key", record.getIdempotencyKey());
        headers.put("queuelens-queue", queue.getName());
        headers.put("attempt-count", record.getAttemptCount());

        try {
            PublishOutcome outcome = rabbitTemplate.execute(channel -> {
                AtomicBoolean returned = new AtomicBoolean(false);
                ReturnListener returnListener =
                        (replyCode, replyText, exchange, routingKey, properties, body) ->
                                returned.set(true);
                channel.addReturnListener(returnListener);
                try {
                    channel.confirmSelect();
                    // mandatory: an unroutable send must come back as a return
                    // instead of being dropped after a successful confirm.
                    channel.basicPublish("", workQueue, true,
                            properties(record, headers),
                            record.getPayload().getBytes(StandardCharsets.UTF_8));
                    boolean confirmed = channel.waitForConfirms(CONFIRM_TIMEOUT_MS);
                    // The broker sends basic.return before basic.ack, and the
                    // client dispatches both on the frame thread in order, so
                    // the flag is set by the time the confirm unblocks us.
                    return new PublishOutcome(confirmed, returned.get());
                } finally {
                    channel.removeReturnListener(returnListener);
                }
            });
            if (outcome != null && outcome.returned()) {
                throw new BrokerUnavailableException(
                        "Broker accepted message " + record.getBrokerMessageId()
                                + " for queue '" + queue.getName() + "' but routed it nowhere: "
                                + "work queue '" + workQueue + "' does not exist");
            }
            if (outcome == null || !outcome.confirmed()) {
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

    /** Result of one confirmed send: whether the broker accepted it and whether it routed. */
    private record PublishOutcome(boolean confirmed, boolean returned) {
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
