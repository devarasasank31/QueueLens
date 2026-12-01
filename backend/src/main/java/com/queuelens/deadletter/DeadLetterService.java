package com.queuelens.deadletter;

import java.time.Instant;
import java.util.UUID;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import com.queuelens.broker.BrokerPublisher;
import com.queuelens.common.PageResponse;
import com.queuelens.exception.ConflictException;
import com.queuelens.exception.InvalidRequestException;
import com.queuelens.exception.NotFoundException;
import com.queuelens.history.AuditEvent;
import com.queuelens.history.AuditEventRepository;
import com.queuelens.message.MessageRecord;
import com.queuelens.message.MessageRecordRepository;
import com.queuelens.message.MessageState;
import com.queuelens.queue.QueueConfiguration;
import com.queuelens.queue.QueueConfigurationRepository;
import com.queuelens.queue.QueueStatus;

/**
 * Dead-letter browsing and the operator actions on one queue's records.
 *
 * <p>{@link #replay} re-publishes a {@code PARKED} record's payload to an
 * {@code ACTIVE} queue's work queue. A record whose source row survives is
 * first claimed {@code DEAD_LETTERED -> PUBLISHED} (so a running consumer
 * can never receive the re-published copy while the row still reads settled
 * and ack it away as a duplicate), the broker send is confirmed, and only
 * then does the row move to {@code QUEUED} — the same
 * store-then-confirm-then-transition ordering as the original publish, so a
 * broker outage leaves the replay resumable instead of a {@code QUEUED} row
 * with no copy on the broker. A record without a surviving source row
 * replays as a fresh message keyed {@code dl-replay-<recordId>}. Either way
 * the record becomes {@code REPLAYED} and the action is audited. The replay
 * keeps the message's attempt history: a replay that fails again returns to
 * the dead-letter it came from rather than getting a fresh retry budget.</p>
 *
 * <p>{@link #dismiss} only marks a {@code PARKED} record {@code DISMISSED}
 * so it drops out of the operator's work queue. Both actions are guarded —
 * only {@code PARKED} records act, a replay additionally requires an
 * {@code ACTIVE} queue — and answer 409 when the current state no longer
 * allows them.</p>
 */
@Service
public class DeadLetterService {

    static final String TARGET_QUEUE = "QUEUE";

    private final QueueConfigurationRepository queueRepository;
    private final DeadLetterRecordRepository deadLetterRecordRepository;
    private final MessageRecordRepository messageRecordRepository;
    private final AuditEventRepository auditEventRepository;
    private final BrokerPublisher brokerPublisher;
    private final TransactionTemplate transactionTemplate;

    public DeadLetterService(QueueConfigurationRepository queueRepository,
                             DeadLetterRecordRepository deadLetterRecordRepository,
                             MessageRecordRepository messageRecordRepository,
                             AuditEventRepository auditEventRepository,
                             BrokerPublisher brokerPublisher,
                             TransactionTemplate transactionTemplate) {
        this.queueRepository = queueRepository;
        this.deadLetterRecordRepository = deadLetterRecordRepository;
        this.messageRecordRepository = messageRecordRepository;
        this.auditEventRepository = auditEventRepository;
        this.brokerPublisher = brokerPublisher;
        this.transactionTemplate = transactionTemplate;
    }

    /**
     * Lists the queue's dead-letter history, newest failed first, with an
     * optional state filter.
     */
    @Transactional(readOnly = true)
    public PageResponse<DeadLetterResponse> list(UUID queueId, String state,
                                                 Pageable pageable) {
        requireQueue(queueId);
        DeadLetterState filter = parseState(state);
        Page<DeadLetterRecord> page = filter == null
                ? deadLetterRecordRepository.findByQueueIdOrderByFailedAtDesc(queueId, pageable)
                : deadLetterRecordRepository.findByQueueIdAndStateOrderByFailedAtDesc(
                        queueId, filter, pageable);
        return PageResponse.from(page.map(DeadLetterResponse::from));
    }

    /**
     * Re-publishes a parked dead-letter to its queue and marks the record
     * {@code REPLAYED}.
     *
     * @throws NotFoundException if the queue or record does not exist
     * @throws ConflictException if the record is not {@code PARKED} or the
     *         queue is not {@code ACTIVE}
     * @throws com.queuelens.exception.BrokerUnavailableException if the
     *         broker does not confirm the send; the claimed row stays
     *         {@code PUBLISHED} so the replay can simply be retried
     */
    public DeadLetterResponse replay(UUID queueId, UUID deadLetterId, String actor) {
        ReplayPlan plan = transactionTemplate.execute(
                status -> planReplay(queueId, deadLetterId));
        if (plan == null) {
            throw new IllegalStateException("Replay planning produced no result");
        }
        if (plan.publish()) {
            // Outside the transaction: the broker must confirm before the
            // row may read QUEUED, and a broker failure must not roll back
            // the claim that makes the replay resumable.
            brokerPublisher.publishConfirmed(plan.queue(), plan.row());
        }
        DeadLetterResponse response = transactionTemplate.execute(
                status -> finishReplay(plan, actor));
        if (response == null) {
            throw new IllegalStateException("Replay finish produced no result");
        }
        return response;
    }

    /**
     * Marks a parked record dismissed; the payload is kept for the audit
     * trail but drops out of the operator's work queue.
     *
     * @throws NotFoundException if the queue or record does not exist
     * @throws ConflictException if the record is no longer {@code PARKED}
     */
    @Transactional
    public DeadLetterResponse dismiss(UUID queueId, UUID deadLetterId, String actor) {
        DeadLetterRecord record = requireForQueue(queueId, deadLetterId);
        if (record.getState() != DeadLetterState.PARKED) {
            throw new ConflictException("Dead-letter " + deadLetterId + " is "
                    + record.getState() + "; only PARKED records can be dismissed");
        }
        record.markDismissed();
        auditEventRepository.save(new AuditEvent(
                AuditEvent.AuditAction.DEAD_LETTER_DISMISSED, actor, TARGET_QUEUE, queueId,
                "Dismissed dead-letter " + record.getId() + " (message "
                        + record.getBrokerMessageId() + ")", Instant.now()));
        return DeadLetterResponse.from(record);
    }

    /**
     * Validates the replay and resolves (or creates) the row to publish:
     * the surviving source row, a row an interrupted earlier replay left
     * behind (resumed), or a fresh row keyed {@code dl-replay-<recordId>}.
     * When the source row still reads {@code DEAD_LETTERED} it is claimed
     * {@code -> PUBLISHED} here, inside the transaction, before any copy
     * reaches the broker.
     */
    private ReplayPlan planReplay(UUID queueId, UUID deadLetterId) {
        DeadLetterRecord record = requireForQueue(queueId, deadLetterId);
        if (record.getState() != DeadLetterState.PARKED) {
            throw new ConflictException("Dead-letter " + deadLetterId + " is "
                    + record.getState() + "; only PARKED records can be replayed");
        }
        QueueConfiguration queue = record.getQueue();
        if (queue.getStatus() != QueueStatus.ACTIVE) {
            throw new ConflictException("Cannot replay to queue '" + queue.getName()
                    + "' in status " + queue.getStatus());
        }

        MessageRecord row = resolveRow(queue, record);
        if (row.getState() == MessageState.DEAD_LETTERED) {
            int claimed = messageRecordRepository.markPublishedIfDeadLettered(row.getId());
            // 0 means a concurrent action moved the row out of DEAD_LETTERED
            // between the read and the claim; it is then no longer ours to
            // publish (whoever moved it owns the copy).
            return new ReplayPlan(queue, row, claimed == 1, deadLetterId);
        }
        boolean publish = row.getState() == MessageState.PUBLISHED;
        return new ReplayPlan(queue, row, publish, deadLetterId);
    }

    /** Source row, interrupted-replay leftover, or a fresh replay row. */
    private MessageRecord resolveRow(QueueConfiguration queue, DeadLetterRecord record) {
        if (record.getSourceMessageId() != null) {
            MessageRecord source = messageRecordRepository
                    .findById(record.getSourceMessageId()).orElse(null);
            if (source != null) {
                return source;
            }
        }
        String replayKey = "dl-replay-" + record.getId();
        MessageRecord leftover = messageRecordRepository
                .findByQueueIdAndIdempotencyKey(queue.getId(), replayKey).orElse(null);
        if (leftover != null) {
            return leftover;
        }
        return messageRecordRepository.saveAndFlush(new MessageRecord(
                queue, UUID.randomUUID().toString(), replayKey, record.getPayload(),
                Instant.now()));
    }

    /** Commits the transition the confirmed send unlocked, then marks the record. */
    private DeadLetterResponse finishReplay(ReplayPlan plan, String actor) {
        if (plan.publish()) {
            messageRecordRepository.markQueuedIfPublished(plan.row().getId(), Instant.now());
        }
        DeadLetterRecord record = deadLetterRecordRepository.findById(plan.deadLetterId())
                .orElseThrow(() -> new NotFoundException(
                        "Dead-letter " + plan.deadLetterId() + " was not found"));
        record.markReplayed(Instant.now());
        auditEventRepository.save(new AuditEvent(
                AuditEvent.AuditAction.DEAD_LETTER_REPLAYED, actor, TARGET_QUEUE,
                plan.queue().getId(),
                "Replayed dead-letter " + record.getId() + " (message "
                        + record.getBrokerMessageId() + ") to queue '"
                        + plan.queue().getName() + "'", Instant.now()));
        return DeadLetterResponse.from(record);
    }

    private DeadLetterRecord requireForQueue(UUID queueId, UUID deadLetterId) {
        requireQueue(queueId);
        DeadLetterRecord record = deadLetterRecordRepository.findById(deadLetterId)
                .orElseThrow(() -> new NotFoundException(
                        "Dead-letter " + deadLetterId + " was not found"));
        if (!record.getQueue().getId().equals(queueId)) {
            throw new NotFoundException("Dead-letter " + deadLetterId
                    + " does not belong to queue " + queueId);
        }
        return record;
    }

    private QueueConfiguration requireQueue(UUID queueId) {
        return queueRepository.findById(queueId)
                .orElseThrow(() -> new NotFoundException("Queue " + queueId + " was not found"));
    }

    private DeadLetterState parseState(String state) {
        if (state == null || state.isBlank()) {
            return null;
        }
        try {
            return DeadLetterState.valueOf(state.toUpperCase());
        } catch (IllegalArgumentException ex) {
            throw new InvalidRequestException("Unknown state '" + state
                    + "'; expected one of PARKED, REPLAYED, DISMISSED");
        }
    }

    /** Queue, row, and whether this replay still owes the broker a send. */
    private record ReplayPlan(QueueConfiguration queue, MessageRecord row, boolean publish,
                              UUID deadLetterId) {
    }
}
