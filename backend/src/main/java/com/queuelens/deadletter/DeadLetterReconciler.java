package com.queuelens.deadletter;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import com.queuelens.broker.BrokerTopology;
import com.queuelens.history.AuditEvent;
import com.queuelens.history.AuditEventRepository;
import com.queuelens.message.MessageRecord;
import com.queuelens.message.MessageRecordRepository;
import com.queuelens.message.MessageState;
import com.queuelens.message.ProcessingAttempt;
import com.queuelens.message.ProcessingAttemptRepository;
import com.queuelens.queue.QueueConfiguration;
import com.queuelens.queue.QueueConfigurationRepository;
import com.rabbitmq.client.GetResponse;

/**
 * Keeps the database and the broker's dead-letter queue in agreement.
 *
 * <p>Two call sites share one idempotent recording path
 * ({@link #recordOrConfirm}):</p>
 *
 * <ol>
 *   <li><b>at failure time</b> — when the consumer rejects a delivery, it
 *       records the {@link DeadLetterRecord} first (best effort) so the row
 *       becomes {@code DEAD_LETTERED} before the broker routes the copy to
 *       {@code ql.dlq.&lt;queue&gt;};</li>
 *   <li><b>at consumer start</b> — {@link #sweep} drains whatever the broker
 *       holds that the database never saw, which is what a database outage
 *       during a reject (or a crash inside the handler) leaves behind.</li>
 * </ol>
 *
 * <p>The database is the control plane: once a delivery is recorded, the
 * broker copy is acknowledged away by the sweep (or retained only for
 * deliveries that carry no {@code message_id}, which cannot be represented
 * and are kept in the DLQ for broker-side inspection). Recording is keyed by
 * broker message id, so replaying a sweep can never duplicate a record.</p>
 */
@Component
public class DeadLetterReconciler {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterReconciler.class);

    /** Upper bound on deliveries fetched in one sweep; the rest wait for the next start. */
    private static final int MAX_SWEEP_PER_START = 10_000;

    private final RabbitTemplate rabbitTemplate;
    private final TransactionTemplate transactionTemplate;
    private final QueueConfigurationRepository queueRepository;
    private final MessageRecordRepository messageRecordRepository;
    private final ProcessingAttemptRepository attemptRepository;
    private final DeadLetterRecordRepository deadLetterRecordRepository;
    private final AuditEventRepository auditEventRepository;

    public DeadLetterReconciler(RabbitTemplate rabbitTemplate,
                                TransactionTemplate transactionTemplate,
                                QueueConfigurationRepository queueRepository,
                                MessageRecordRepository messageRecordRepository,
                                ProcessingAttemptRepository attemptRepository,
                                DeadLetterRecordRepository deadLetterRecordRepository,
                                AuditEventRepository auditEventRepository) {
        this.rabbitTemplate = rabbitTemplate;
        this.transactionTemplate = transactionTemplate;
        this.queueRepository = queueRepository;
        this.messageRecordRepository = messageRecordRepository;
        this.attemptRepository = attemptRepository;
        this.deadLetterRecordRepository = deadLetterRecordRepository;
        this.auditEventRepository = auditEventRepository;
    }

    /**
     * Closes every {@code IN_FLIGHT} attempt of {@code record} — an attempt
     * whose consumer died, or whose message was dead-lettered, before it could
     * finish. Shared by redelivery recovery and dead-letter recording so an
     * interrupted attempt can never dangle forever and skew attempt history.
     *
     * @return whether any attempt was actually completed
     */
    public boolean completeOrphanedAttempts(MessageRecord record,
                                            ProcessingAttempt.AttemptOutcome outcome,
                                            String errorDetail, Instant now) {
        List<ProcessingAttempt> orphans = attemptRepository.findByMessageIdAndOutcome(
                record.getId(), ProcessingAttempt.AttemptOutcome.IN_FLIGHT);
        for (ProcessingAttempt orphan : orphans) {
            long durationMs = Math.max(0,
                    Duration.between(orphan.getStartedAt(), now).toMillis());
            orphan.complete(outcome, now, durationMs, errorDetail);
        }
        return !orphans.isEmpty();
    }

    /**
     * Records the dead-lettering of {@code brokerMessageId} on {@code queueId}
     * in one transaction: the source row (when it exists and is still pending)
     * moves to {@code DEAD_LETTERED} with its interrupted attempts closed, a
     * parked {@link DeadLetterRecord} captures the payload and cause, and an
     * audit entry is written. Never throws — a recording that cannot be
     * persisted reports {@link RecordOutcome#FAILED} so callers can leave the
     * broker copy in place for a later sweep.
     */
    public RecordOutcome recordOrConfirm(UUID queueId, String brokerMessageId, String payload,
                                         String failureReason,
                                         ProcessingAttempt.AttemptOutcome orphanOutcome) {
        try {
            RecordOutcome outcome = transactionTemplate.execute(status ->
                    persistDeadLetter(queueId, brokerMessageId, payload, failureReason,
                            orphanOutcome));
            return outcome == null ? RecordOutcome.FAILED : outcome;
        } catch (RuntimeException ex) {
            log.error("Could not record dead-letter for message {} (queue {}): {}",
                    brokerMessageId, queueId, ex.getMessage());
            return RecordOutcome.FAILED;
        }
    }

    /**
     * Fetches the queue's dead-letter queue and records everything the
     * database has not seen, acknowledging each recorded delivery. Called
     * before a consumer starts: a residue left by a failed recording is
     * reconciled instead of silently diverging from the database. Best
     * effort — broker or database trouble is logged, never thrown, so it
     * cannot prevent the consumer from starting.
     *
     * @return the number of newly created dead-letter records
     */
    public int sweep(QueueConfiguration queue) {
        String deadLetterQueue = BrokerTopology.deadLetterQueueName(queue.getName());
        try {
            Integer recorded = rabbitTemplate.execute(channel -> {
                List<GetResponse> batch = new ArrayList<>();
                GetResponse fetched;
                while (batch.size() < MAX_SWEEP_PER_START
                        && (fetched = channel.basicGet(deadLetterQueue, false)) != null) {
                    batch.add(fetched);
                }
                GetResponse probe = batch.size() >= MAX_SWEEP_PER_START
                        ? channel.basicGet(deadLetterQueue, false)
                        : null;
                int created = 0;
                for (GetResponse delivery : batch) {
                    long deliveryTag = delivery.getEnvelope().getDeliveryTag();
                    String brokerMessageId = delivery.getProps().getMessageId();
                    if (brokerMessageId == null) {
                        // No identity to record it under. Keep it in the DLQ
                        // for broker-side inspection; nothing is fetched again
                        // in this sweep, so requeueing cannot loop.
                        channel.basicNack(deliveryTag, false, true);
                        continue;
                    }
                    String body = new String(delivery.getBody(), StandardCharsets.UTF_8);
                    RecordOutcome outcome = recordOrConfirm(queue.getId(), brokerMessageId, body,
                            brokerDeadLetterReason(delivery),
                            ProcessingAttempt.AttemptOutcome.INTERRUPTED);
                    if (outcome == RecordOutcome.FAILED) {
                        channel.basicNack(deliveryTag, false, true);
                    } else {
                        channel.basicAck(deliveryTag, false);
                        if (outcome == RecordOutcome.RECORDED) {
                            created++;
                        }
                    }
                }
                if (probe != null) {
                    channel.basicNack(probe.getEnvelope().getDeliveryTag(), false, true);
                    log.warn("Dead-letter sweep of '{}' was capped at {} deliveries; "
                                    + "the remainder is reconciled at the next consumer start",
                            deadLetterQueue, MAX_SWEEP_PER_START);
                }
                return created;
            });
            return recorded == null ? 0 : recorded;
        } catch (AmqpException ex) {
            log.warn("Could not sweep dead-letter queue '{}': {}", deadLetterQueue,
                    ex.getMessage());
            return 0;
        }
    }

    private RecordOutcome persistDeadLetter(UUID queueId, String brokerMessageId, String payload,
                                            String failureReason,
                                            ProcessingAttempt.AttemptOutcome orphanOutcome) {
        boolean alreadyRecorded = deadLetterRecordRepository
                .findByBrokerMessageId(brokerMessageId).isPresent();
        QueueConfiguration queue = queueRepository.findById(queueId).orElse(null);
        if (queue == null) {
            log.error("Cannot record dead-letter for message {}: queue {} no longer exists",
                    brokerMessageId, queueId);
            return RecordOutcome.FAILED;
        }
        MessageRecord record = messageRecordRepository.findByBrokerMessageId(brokerMessageId)
                .orElse(null);
        if (record != null && (record.getState() == MessageState.ACKNOWLEDGED
                || record.getState() == MessageState.EXPIRED)) {
            // The row already finished; this delivery is a stale duplicate of
            // work that was settled, so it is dropped rather than re-parked.
            log.debug("Dropping stale dead-letter copy of message {} (source is {})",
                    brokerMessageId, record.getState());
            return RecordOutcome.SOURCE_SETTLED;
        }
        Instant now = Instant.now();
        // Reconcile the source row: a fresh recording always parks it, but a
        // repeat recording only does so while a live delivery is being
        // settled (PROCESSING/FAILED). A stale copy that surfaces after the
        // message was replayed — the row reads QUEUED again — must not drag
        // it back to DEAD_LETTERED; the row is left for the delivery in hand.
        boolean reconcileRow = record != null && (!alreadyRecorded
                || record.getState() == MessageState.PROCESSING
                || record.getState() == MessageState.FAILED);
        if (reconcileRow) {
            // A dead-lettered row must never keep an attempt in flight.
            completeOrphanedAttempts(record, orphanOutcome, failureReason, now);
            record.setState(MessageState.DEAD_LETTERED);
            record.setLastError(failureReason);
            messageRecordRepository.save(record);
        }
        if (alreadyRecorded) {
            // A replay can dead-letter the same message again: the source row
            // has been reconciled above, but the parked record and its audit
            // entry stay singular (keyed by broker message id).
            return RecordOutcome.ALREADY_RECORDED;
        }
        int retries = record == null ? 0 : Math.max(0, record.getAttemptCount() - 1);
        deadLetterRecordRepository.save(new DeadLetterRecord(queue, brokerMessageId, payload,
                failureReason, retries, now, record == null ? null : record.getId()));
        auditEventRepository.save(new AuditEvent(
                AuditEvent.AuditAction.MESSAGE_DEAD_LETTERED, "system", "QUEUE", queueId,
                "Dead-lettered message " + brokerMessageId, now));
        log.info("Recorded dead-letter for message {} on queue '{}'",
                brokerMessageId, queue.getName());
        return RecordOutcome.RECORDED;
    }

    /** Describes how the broker dead-lettered a delivery, from its x-death header. */
    private static String brokerDeadLetterReason(GetResponse delivery) {
        Object headers = delivery.getProps().getHeaders();
        if (headers instanceof java.util.Map<?, ?> map) {
            Object xDeath = map.get("x-death");
            if (xDeath instanceof List<?> entries && !entries.isEmpty()
                    && entries.getFirst() instanceof java.util.Map<?, ?> first) {
                return "Dead-lettered by the broker (reason=" + first.get("reason")
                        + ", x-death count=" + first.get("count")
                        + "); recorded during reconciliation";
            }
        }
        return "Dead-lettered by the broker; recorded during reconciliation";
    }

    /** Result of one recording attempt; drives ack/nack decisions in the sweep. */
    public enum RecordOutcome {
        /** A new dead-letter record (and audit entry) was written. */
        RECORDED,
        /** The message was already recorded; nothing was written. */
        ALREADY_RECORDED,
        /** The source row had already finished; the duplicate copy is dropped. */
        SOURCE_SETTLED,
        /** Recording failed (database trouble); the broker copy is kept. */
        FAILED
    }
}
