package com.queuelens.consumer;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import com.queuelens.deadletter.DeadLetterReconciler;
import com.queuelens.message.MessageRecord;
import com.queuelens.message.MessageRecordRepository;
import com.queuelens.message.MessageState;
import com.queuelens.message.ProcessingAttempt;
import com.queuelens.message.ProcessingAttemptRepository;
import com.queuelens.queue.RetryPolicy;
import com.rabbitmq.client.Channel;

/**
 * Settles one broker delivery, in this order:
 *
 * <ol>
 *   <li><b>recover</b> (transaction, only when the broker flags the delivery
 *       as redelivered): a message coming back after its consumer died is
 *       moved {@code PROCESSING → REQUEUED} and its dangling attempt is
 *       closed as {@code INTERRUPTED}, so a crash can never leave an attempt
 *       in flight forever;</li>
 *   <li><b>begin</b> (transaction): load the row by {@code message_id},
 *       guard against duplicates, move it to {@code PROCESSING}, bump the
 *       attempt counter, and insert an {@code IN_FLIGHT}
 *       {@link ProcessingAttempt};</li>
 *   <li><b>process</b> (no transaction): run the {@link MessageProcessor} —
 *       database transactions are never held across the processing delay;</li>
 *   <li><b>finish</b> (transaction): write the outcome —
 *       {@code ACKNOWLEDGED} with a {@code SUCCESS} attempt, or the failure
 *       decision: with no retry policy the row stops at {@code FAILED}; with
 *       a policy that still has attempts it parks {@code RETRY_PENDING} with
 *       a due time for the scheduler; with the attempts exhausted it fails
 *       and is dead-lettered through the reconciler;</li>
 *   <li><b>ack</b>: the broker delivery is acknowledged only after the
 *       outcome is committed, so a crash in between simply redelivers
 *       (at-least-once) instead of losing the result. A delivery whose
 *       retries were exhausted is acknowledged only once the dead-letter is
 *       recorded; if recording failed, it is rejected so the copy waits in
 *       the dead-letter queue for the sweep on the next consumer start.</li>
 * </ol>
 *
 * <p>Deliveries that no longer map to a row (purged mid-flight, or already
 * settled) are acknowledged and skipped. Deliveries that fail unexpectedly —
 * an infrastructure error, or a processor that throws anything other than
 * {@link MessageProcessingException} — are recorded as dead-letters (best
 * effort; the sweep on the next consumer start reconciles a failed
 * recording) and rejected without requeue, which routes them to the queue's
 * dead-letter queue instead of acking them away or requeue-looping.
 * Deliveries without a {@code message_id} cannot be recorded at all: they
 * are rejected and remain in the DLQ for broker-side inspection.</p>
 */
@Component
public class ConsumerMessageHandler {

    private static final Logger log = LoggerFactory.getLogger(ConsumerMessageHandler.class);

    private final MessageRecordRepository messageRecordRepository;
    private final ProcessingAttemptRepository attemptRepository;
    private final TransactionTemplate transactionTemplate;
    private final MessageProcessor messageProcessor;
    private final DeadLetterReconciler deadLetterReconciler;

    public ConsumerMessageHandler(MessageRecordRepository messageRecordRepository,
                                  ProcessingAttemptRepository attemptRepository,
                                  TransactionTemplate transactionTemplate,
                                  MessageProcessor messageProcessor,
                                  DeadLetterReconciler deadLetterReconciler) {
        this.messageRecordRepository = messageRecordRepository;
        this.attemptRepository = attemptRepository;
        this.transactionTemplate = transactionTemplate;
        this.messageProcessor = messageProcessor;
        this.deadLetterReconciler = deadLetterReconciler;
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
            log.warn("Rejecting delivery without a message id for queue {} "
                            + "(it stays in the dead-letter queue: no identity to record it under)",
                    queueId);
            channel.basicReject(deliveryTag, false);
            return;
        }
        String payload = new String(message.getBody(), StandardCharsets.UTF_8);
        boolean redelivered = message.getMessageProperties().isRedelivered();
        try {
            if (processDelivery(queueId, consumer, brokerMessageId, redelivered, payload)) {
                channel.basicAck(deliveryTag, false);
            } else {
                // Retries exhausted and the dead-letter could not be recorded
                // (database trouble). Reject so the DLX routes a copy to the
                // dead-letter queue, where the sweep on the next consumer
                // start reconciles it — acking would destroy the only copy.
                channel.basicReject(deliveryTag, false);
            }
        } catch (DeliverySkippedException skipped) {
            // Already settled (or gone) in the database — acknowledge so the
            // broker never hands it out again.
            log.debug("Acknowledging skipped delivery of {} for queue {}: {}",
                    brokerMessageId, queueId, skipped.getMessage());
            channel.basicAck(deliveryTag, false);
        } catch (RuntimeException ex) {
            // The row could not be settled (e.g. database outage, or a
            // processor that crashed unexpectedly). Record the dead-letter
            // first — best effort: if the database is what failed, the sweep
            // on the next consumer start reconciles the residue — then reject
            // without requeue so the dead-letter exchange takes the message
            // rather than acking it away or requeue-looping.
            log.error("Rejecting message {} for queue {} after a processing error",
                    brokerMessageId, queueId, ex);
            deadLetterReconciler.recordOrConfirm(queueId, brokerMessageId, payload,
                    "Processing failed: " + ex,
                    ProcessingAttempt.AttemptOutcome.FAILURE);
            channel.basicReject(deliveryTag, false);
        }
    }

    /**
     * Runs the full settle pipeline for one delivery and reports how the
     * broker copy should be acknowledged: {@code true} for ack, {@code false}
     * when retries were exhausted and the dead-letter recording failed (the
     * copy must then survive in the DLQ for the sweep).
     */
    private boolean processDelivery(UUID queueId, ConsumerInstance consumer, String brokerMessageId,
                                    boolean redelivered, String payload) {
        if (redelivered) {
            // The broker is redelivering a delivery whose consumer died before
            // acknowledging. Close the interrupted attempt in its own
            // transaction first so the REQUEUED state is committed: a crash
            // between recovery and the new attempt then leaves a truthful row
            // (pending, awaiting reprocessing) instead of a dangling one.
            transactionTemplate.executeWithoutResult(status ->
                    recoverInterruptedAttempt(queueId, brokerMessageId));
        }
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
            return true;
        }
        log.debug("Processing failed for message {} on queue {}: {}",
                start.messageId(), start.queueName(), failure);
        final String failureMessage = failure;
        FailureOutcome outcome = transactionTemplate.execute(
                status -> finishFailure(start, durationMs, failureMessage));
        if (outcome == FailureOutcome.EXHAUSTED) {
            // The policy has no attempts left: park the message as a
            // dead-letter through the reconciler, exactly as an
            // infrastructure failure is parked, now that its failure commit
            // is durable.
            DeadLetterReconciler.RecordOutcome recorded =
                    deadLetterReconciler.recordOrConfirm(queueId, brokerMessageId, payload,
                            failureMessage, ProcessingAttempt.AttemptOutcome.FAILURE);
            return recorded != DeadLetterReconciler.RecordOutcome.FAILED;
        }
        return true;
    }

    /**
     * Closes the attempt a dead consumer left behind and parks the row as
     * {@code REQUEUED}: the delivery in hand is the broker's redelivery of
     * that interrupted work (at-least-once), and the committed REQUEUED state
     * survives a crash before the new attempt starts. Rows that are not
     * mid-flight (late or duplicate redeliveries) are left for
     * {@link #beginAttempt} to settle.
     */
    private void recoverInterruptedAttempt(UUID queueId, String brokerMessageId) {
        MessageRecord record = messageRecordRepository.findByBrokerMessageId(brokerMessageId)
                .orElse(null);
        if (record == null || !record.getQueue().getId().equals(queueId)
                || record.getState() != MessageState.PROCESSING) {
            return;
        }
        Instant now = Instant.now();
        boolean recovered = deadLetterReconciler.completeOrphanedAttempts(record,
                ProcessingAttempt.AttemptOutcome.INTERRUPTED,
                "Attempt interrupted before completion (consumer died mid-flight); "
                        + "message redelivered",
                now);
        if (recovered) {
            record.setState(MessageState.REQUEUED);
            record.setLastError("Attempt " + record.getAttemptCount()
                    + " was interrupted before completion; message redelivered");
            log.info("Recovered interrupted attempt for message {} on queue {}",
                    brokerMessageId, queueId);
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
        if (state == MessageState.PROCESSING) {
            // Safety net for a redelivery the broker did not flag (or a row
            // whose recovery never ran): close the dangling attempt here so
            // two attempts can never be in flight for one row.
            deadLetterReconciler.completeOrphanedAttempts(record,
                    ProcessingAttempt.AttemptOutcome.INTERRUPTED,
                    "Attempt interrupted before completion (redelivered)", now);
        }
        int attemptNo = record.getAttemptCount() + 1;
        record.setState(MessageState.PROCESSING);
        record.setAttemptCount(attemptNo);
        record.setProcessingStartedAt(now);
        record.setConsumerId(consumer.id());
        // The due time only means something while the row waits for its next
        // delivery; a fresh attempt clears it (the finish decision sets it
        // again if this attempt fails and a retry is scheduled).
        record.setNextRetryAt(null);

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

    private FailureOutcome finishFailure(Start start, long durationMs, String failure) {
        MessageRecord record = messageRecordRepository.findById(start.messageId())
                .orElseThrow(() -> new DeliverySkippedException(
                        "row for " + start.messageId() + " disappeared before completion"));
        FailureOutcome outcome = FailureOutcome.FAILED;
        if (record.getState() == MessageState.PROCESSING) {
            RetryPolicy policy = record.getQueue().getRetryPolicy();
            Instant now = Instant.now();
            if (policy != null && start.attemptNo() < policy.getMaxAttempts()) {
                // Attempts remain under the policy: park the row with its
                // backoff due time; the scheduler re-publishes it when due.
                record.setState(MessageState.RETRY_PENDING);
                record.setNextRetryAt(now.plusMillis(
                        policy.backoffDelayFor(start.attemptNo())));
                outcome = FailureOutcome.RETRY_SCHEDULED;
            } else {
                // No policy (failures stay FAILED for manual inspection) or
                // the attempts are exhausted (maxAttempts counts every
                // attempt including the first): the caller dead-letters an
                // exhausted row after this commit.
                record.setState(MessageState.FAILED);
                record.setNextRetryAt(null);
                outcome = policy == null ? FailureOutcome.FAILED
                        : FailureOutcome.EXHAUSTED;
            }
            record.setLastProcessingMs(durationMs);
            record.setLastError(failure);
        }
        ProcessingAttempt attempt = attemptRepository.findById(start.attemptId())
                .orElseThrow(() -> new DeliverySkippedException(
                        "attempt for " + start.messageId() + " disappeared before completion"));
        attempt.complete(ProcessingAttempt.AttemptOutcome.FAILURE, Instant.now(), durationMs,
                failure);
        return outcome;
    }

    /** How the finish-failure transaction settled the row; drives the broker ack. */
    private enum FailureOutcome {
        /** No policy (or a concurrently settled row): parked FAILED. */
        FAILED,
        /** Policy in force with attempts left: parked RETRY_PENDING, due later. */
        RETRY_SCHEDULED,
        /** Policy in force, attempts exhausted: dead-letter after this commit. */
        EXHAUSTED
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
