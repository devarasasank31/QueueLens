package com.queuelens.consumer;

import java.time.Instant;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import com.queuelens.message.MessageRecord;
import com.queuelens.message.MessageRecordRepository;
import com.queuelens.message.MessageState;
import com.queuelens.message.ProcessingAttempt;
import com.queuelens.message.ProcessingAttemptRepository;
import com.rabbitmq.client.Channel;

/**
 * Settles one broker delivery, in this order:
 *
 * <ol>
 *   <li><b>begin</b> (transaction): load the row by {@code message_id},
 *       guard against duplicates, move it to {@code PROCESSING}, bump the
 *       attempt counter, and insert an {@code IN_FLIGHT}
 *       {@link ProcessingAttempt};</li>
 *   <li><b>process</b> (no transaction): run the {@link MessageProcessor} —
 *       database transactions are never held across the processing delay;</li>
 *   <li><b>finish</b> (transaction): write the outcome —
 *       {@code ACKNOWLEDGED} with a {@code SUCCESS} attempt, or
 *       {@code FAILED} with a {@code FAILURE} attempt carrying the error;</li>
 *   <li><b>ack</b>: the broker delivery is acknowledged only after the
 *       outcome is committed, so a crash in between simply redelivers
 *       (at-least-once) instead of losing the result.</li>
 * </ol>
 *
 * <p>Deliveries that no longer map to a row (purged mid-flight, or already
 * settled) are acknowledged and skipped. Deliveries the database cannot
 * settle are rejected without requeue, which routes them to the queue's
 * dead-letter queue instead of acking them away or requeue-looping.</p>
 */
@Component
public class ConsumerMessageHandler {

    private static final Logger log = LoggerFactory.getLogger(ConsumerMessageHandler.class);

    private final MessageRecordRepository messageRecordRepository;
    private final ProcessingAttemptRepository attemptRepository;
    private final TransactionTemplate transactionTemplate;
    private final MessageProcessor messageProcessor;

    public ConsumerMessageHandler(MessageRecordRepository messageRecordRepository,
                                  ProcessingAttemptRepository attemptRepository,
                                  TransactionTemplate transactionTemplate,
                                  MessageProcessor messageProcessor) {
        this.messageRecordRepository = messageRecordRepository;
        this.attemptRepository = attemptRepository;
        this.transactionTemplate = transactionTemplate;
        this.messageProcessor = messageProcessor;
    }

    /**
     * Invoked on the listener thread for one delivery of the queue's work
     * queue. Always settles the delivery exactly once (ack or reject).
     */
    public void handle(UUID queueId, ConsumerInstance consumer, Message message, Channel channel)
            throws Exception {
        long deliveryTag = message.getMessageProperties().getDeliveryTag();
        String brokerMessageId = message.getMessageProperties().getMessageId();
        if (brokerMessageId == null) {
            log.warn("Rejecting delivery without a message id for queue {}", queueId);
            channel.basicReject(deliveryTag, false);
            return;
        }
        try {
            processDelivery(queueId, consumer, brokerMessageId);
            channel.basicAck(deliveryTag, false);
        } catch (DeliverySkippedException skipped) {
            // Already settled (or gone) in the database — acknowledge so the
            // broker never hands it out again.
            log.debug("Acknowledging skipped delivery of {} for queue {}: {}",
                    brokerMessageId, queueId, skipped.getMessage());
            channel.basicAck(deliveryTag, false);
        } catch (RuntimeException ex) {
            // The row could not be settled (e.g. database outage). Reject
            // without requeue: the dead-letter exchange takes the message
            // rather than acking it away or requeue-looping.
            log.error("Rejecting message {} for queue {} after a processing error",
                    brokerMessageId, queueId, ex);
            channel.basicReject(deliveryTag, false);
        }
    }

    private void processDelivery(UUID queueId, ConsumerInstance consumer, String brokerMessageId) {
        Start start = transactionTemplate.execute(
                status -> beginAttempt(queueId, consumer, brokerMessageId));
        if (start == null) {
            throw new IllegalStateException("Attempt transaction produced no result");
        }

        long beganAt = System.currentTimeMillis();
        String failure;
        try {
            messageProcessor.process(start.queueName(), start.processingDelayMs(), start.payload());
            failure = null;
        } catch (MessageProcessingException expected) {
            failure = expected.getMessage();
        }
        long durationMs = Math.max(0, System.currentTimeMillis() - beganAt);

        if (failure == null) {
            transactionTemplate.executeWithoutResult(
                    status -> finishSuccess(start, durationMs));
        } else {
            log.debug("Processing failed for message {} on queue {}: {}",
                    start.messageId(), start.queueName(), failure);
            final String failureMessage = failure;
            transactionTemplate.executeWithoutResult(
                    status -> finishFailure(start, durationMs, failureMessage));
        }
    }

    /**
     * Moves the row into {@code PROCESSING} and opens an attempt. Rows that
     * are already settled or no longer exist throw
     * {@link DeliverySkippedException} so the caller can ack and move on.
     */
    private Start beginAttempt(UUID queueId, ConsumerInstance consumer, String brokerMessageId) {
        MessageRecord record = messageRecordRepository.findByBrokerMessageId(brokerMessageId)
                .orElseThrow(() -> new DeliverySkippedException(
                        "no row for message " + brokerMessageId));
        if (!record.getQueue().getId().equals(queueId)) {
            throw new DeliverySkippedException(
                    "message " + brokerMessageId + " belongs to another queue");
        }
        MessageState state = record.getState();
        if (state == MessageState.ACKNOWLEDGED
                || state == MessageState.DEAD_LETTERED
                || state == MessageState.EXPIRED) {
            // Duplicate or late delivery of a message that is already settled.
            throw new DeliverySkippedException(
                    "message " + brokerMessageId + " is already " + state);
        }

        Instant now = Instant.now();
        int attemptNo = record.getAttemptCount() + 1;
        record.setState(MessageState.PROCESSING);
        record.setAttemptCount(attemptNo);
        record.setProcessingStartedAt(now);
        record.setConsumerId(consumer.id());

        ProcessingAttempt attempt = new ProcessingAttempt(record, consumer, attemptNo, now);
        attemptRepository.save(attempt);

        return new Start(record.getId(), attempt.getId(), record.getQueue().getName(),
                record.getQueue().getProcessingDelayMs(), record.getPayload(), attemptNo);
    }

    private void finishSuccess(Start start, long durationMs) {
        MessageRecord record = messageRecordRepository.findById(start.messageId())
                .orElseThrow(() -> new DeliverySkippedException(
                        "row for " + start.messageId() + " disappeared before completion"));
        if (record.getState() == MessageState.PROCESSING) {
            record.setState(MessageState.ACKNOWLEDGED);
            record.setAcknowledgedAt(Instant.now());
            record.setLastProcessingMs(durationMs);
            record.setLastError(null);
        }
        ProcessingAttempt attempt = attemptRepository.findById(start.attemptId())
                .orElseThrow(() -> new DeliverySkippedException(
                        "attempt for " + start.messageId() + " disappeared before completion"));
        attempt.complete(ProcessingAttempt.AttemptOutcome.SUCCESS, Instant.now(), durationMs, null);
    }

    private void finishFailure(Start start, long durationMs, String failure) {
        MessageRecord record = messageRecordRepository.findById(start.messageId())
                .orElseThrow(() -> new DeliverySkippedException(
                        "row for " + start.messageId() + " disappeared before completion"));
        if (record.getState() == MessageState.PROCESSING) {
            record.setState(MessageState.FAILED);
            record.setLastProcessingMs(durationMs);
            record.setLastError(failure);
        }
        ProcessingAttempt attempt = attemptRepository.findById(start.attemptId())
                .orElseThrow(() -> new DeliverySkippedException(
                        "attempt for " + start.messageId() + " disappeared before completion"));
        attempt.complete(ProcessingAttempt.AttemptOutcome.FAILURE, Instant.now(), durationMs,
                failure);
    }

    /** Everything one processing run needs, captured inside the begin transaction. */
    private record Start(UUID messageId, UUID attemptId, String queueName,
                         long processingDelayMs, String payload, int attemptNo) {
    }

    /** The delivery has no (further) work to do in the database. */
    private static final class DeliverySkippedException extends RuntimeException {
        DeliverySkippedException(String reason) {
            super(reason);
        }
    }
}
