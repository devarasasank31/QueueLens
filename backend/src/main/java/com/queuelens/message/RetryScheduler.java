package com.queuelens.message;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.domain.PageRequest;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import com.queuelens.broker.BrokerPublisher;
import com.queuelens.exception.BrokerUnavailableException;
import com.queuelens.queue.QueueConfiguration;
import com.queuelens.queue.QueueStatus;

/**
 * Re-publishes messages parked in {@link MessageState#RETRY_PENDING} once
 * their backoff has elapsed.
 *
 * <p>Each tick selects due rows on {@code ACTIVE} queues (oldest first),
 * confirms a broker send, and only then moves the row to {@code QUEUED} with
 * a conditional update — the same store-then-confirm-then-transition
 * ordering as the original publish. A broker outage therefore leaves the row
 * parked with its due time already in the past, so the next tick simply
 * tries again instead of the retry being lost; a row the consumer has
 * already claimed (or another tick has) is never clobbered back out of its
 * current state. Paused and retired queues keep their retries parked until
 * they are active again.</p>
 *
 * <p>The poll interval is {@code queuelens.retry.poll-interval-ms}
 * (default 1000 ms). The test profile sets it to an hour so ordinary tests
 * drive retries explicitly; the scheduler wiring test overrides it down to
 * 100 ms.</p>
 */
@Component
public class RetryScheduler {

    private static final Logger log = LoggerFactory.getLogger(RetryScheduler.class);

    /** Rows claimed per tick; anything left due is picked up by the next one. */
    static final int BATCH_SIZE = 100;

    private final MessageRecordRepository messageRecordRepository;
    private final BrokerPublisher brokerPublisher;
    private final TransactionTemplate transactionTemplate;

    public RetryScheduler(MessageRecordRepository messageRecordRepository,
                          BrokerPublisher brokerPublisher,
                          TransactionTemplate transactionTemplate) {
        this.messageRecordRepository = messageRecordRepository;
        this.brokerPublisher = brokerPublisher;
        this.transactionTemplate = transactionTemplate;
    }

    /**
     * Scheduled entry point; runs on every {@code queuelens.retry.poll-interval-ms}
     * tick. A failing query or a single failing re-publish never stops the
     * poll: the row simply stays due and the next tick retries it.
     */
    @Scheduled(initialDelayString = "${queuelens.retry.poll-interval-ms:1000}",
            fixedDelayString = "${queuelens.retry.poll-interval-ms:1000}")
    public void pollDueRetries() {
        List<MessageRecord> due;
        try {
            due = messageRecordRepository.findDueRetries(Instant.now(),
                    PageRequest.of(0, BATCH_SIZE));
        } catch (RuntimeException ex) {
            log.warn("Could not query due retries: {}", ex.getMessage());
            return;
        }
        for (MessageRecord row : due) {
            try {
                republish(row.getId());
            } catch (RuntimeException ex) {
                log.warn("Could not re-publish retry for message {}: {}",
                        row.getId(), ex.getMessage());
            }
        }
    }

    /**
     * Re-publishes one due row: claim plan in a transaction (still due, still
     * {@code RETRY_PENDING}, queue still {@code ACTIVE}), confirmed send, then
     * the conditional transition. Returns without touching the broker when the
     * row no longer qualifies — another tick, a consumer, or a purge may have
     * settled it since the batch query.
     */
    private void republish(UUID messageId) {
        Plan plan = transactionTemplate.execute(status -> {
            MessageRecord record = messageRecordRepository.findById(messageId).orElse(null);
            if (record == null || record.getState() != MessageState.RETRY_PENDING) {
                return null;
            }
            QueueConfiguration queue = record.getQueue();
            if (queue.getStatus() != QueueStatus.ACTIVE) {
                return null;
            }
            return new Plan(queue, record);
        });
        if (plan == null) {
            return;
        }
        try {
            brokerPublisher.publishConfirmed(plan.queue(), plan.record());
        } catch (BrokerUnavailableException ex) {
            log.warn("Retry re-publish of message {} failed; it stays scheduled: {}",
                    plan.record().getBrokerMessageId(), ex.getMessage());
            return;
        }
        Integer claimed = transactionTemplate.execute(status ->
                messageRecordRepository.markQueuedIfRetrying(plan.record().getId(),
                        Instant.now()));
        if (claimed != null && claimed == 1) {
            log.info("Re-published retry {} for queue '{}'",
                    plan.record().getBrokerMessageId(), plan.queue().getName());
        }
    }

    /** Queue and row captured inside the claim transaction, detached after it. */
    private record Plan(QueueConfiguration queue, MessageRecord record) {
    }
}
