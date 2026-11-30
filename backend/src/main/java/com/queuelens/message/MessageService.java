package com.queuelens.message;

import com.queuelens.broker.BrokerPublisher;
import com.queuelens.broker.BrokerTopology;
import com.queuelens.common.PageResponse;
import com.queuelens.exception.ConflictException;
import com.queuelens.exception.InvalidRequestException;
import com.queuelens.exception.NotFoundException;
import com.queuelens.history.AuditEvent;
import com.queuelens.history.AuditEventRepository;
import com.queuelens.queue.QueueConfiguration;
import com.queuelens.queue.QueueConfigurationRepository;
import com.queuelens.queue.QueueStatus;
import jakarta.persistence.criteria.Predicate;
import jakarta.validation.Valid;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Publishing pipeline: validates queue state and capacity, enforces
 * per-queue idempotency, stores {@link MessageRecord}s, hands confirmed
 * sends to RabbitMQ, and writes audit entries.
 *
 * <p>Writes run inside an explicit {@link TransactionTemplate} so a lost
 * idempotency race (two operators publishing the same key concurrently) can
 * be recovered from: the losing insert fails with a unique-constraint
 * violation, the transaction rolls back, and the winner's message is returned
 * as a replay — without leaving the outer call in a broken state.</p>
 *
 * <p>The store and the broker send are deliberately split: the row is
 * committed as {@code PUBLISHED} first, then the broker is asked to confirm
 * the send, and only a confirm moves the row to {@code QUEUED}. A broker
 * outage therefore leaves a replayable {@code PUBLISHED} row instead of a
 * lost message — retrying with the same idempotency key re-sends it.</p>
 */
@Service
public class MessageService {

    private static final String TARGET_QUEUE = "QUEUE";

    private final QueueConfigurationRepository queueRepository;
    private final MessageRecordRepository messageRecordRepository;
    private final AuditEventRepository auditEventRepository;
    private final TransactionTemplate transactionTemplate;
    private final BrokerPublisher brokerPublisher;
    private final BrokerTopology brokerTopology;

    public MessageService(QueueConfigurationRepository queueRepository,
                          MessageRecordRepository messageRecordRepository,
                          AuditEventRepository auditEventRepository,
                          TransactionTemplate transactionTemplate,
                          BrokerPublisher brokerPublisher,
                          BrokerTopology brokerTopology) {
        this.queueRepository = queueRepository;
        this.messageRecordRepository = messageRecordRepository;
        this.auditEventRepository = auditEventRepository;
        this.transactionTemplate = transactionTemplate;
        this.brokerPublisher = brokerPublisher;
        this.brokerTopology = brokerTopology;
    }

    /**
     * Publishes one message. Returns HTTP 201 semantics ({@code created=true})
     * for a new message and HTTP 200 ({@code created=false}) when the
     * idempotency key already exists.
     *
     * <p>The row is committed first (state {@code PUBLISHED}), then the broker
     * confirms the send, and only a confirm moves the row to {@code QUEUED}.
     * A replay whose row is still {@code PUBLISHED} re-sends it, so a lost
     * confirm or an outage during the original call is recoverable by simply
     * retrying the same key.</p>
     */
    public MessagePublishResult publish(UUID queueId, @Valid MessagePublishRequest request,
                                        String actor) {
        QueueConfiguration queue = requireActiveQueue(queueId);

        Stored stored;
        try {
            stored = transactionTemplate.execute(status -> {
                MessageRecord existing = messageRecordRepository
                        .findByQueueIdAndIdempotencyKey(queueId, request.idempotencyKey())
                        .orElse(null);
                if (existing != null) {
                    return new Stored(existing, false);
                }

                ensureCapacity(queue, 1);

                MessageRecord created = messageRecordRepository.saveAndFlush(new MessageRecord(
                        queue, UUID.randomUUID().toString(), request.idempotencyKey(),
                        request.payload(), Instant.now()));
                auditEventRepository.save(new AuditEvent(
                        AuditEvent.AuditAction.MESSAGE_PUBLISHED, actor, TARGET_QUEUE, queueId,
                        "Published message " + created.getId(), Instant.now()));
                return new Stored(created, true);
            });
        } catch (DataIntegrityViolationException raceLost) {
            // Another transaction committed the same idempotency key first; that
            // caller owns the broker send, so just report its message as a replay.
            MessageRecord winner = messageRecordRepository
                    .findByQueueIdAndIdempotencyKey(queueId, request.idempotencyKey())
                    .orElseThrow(() -> raceLost);
            return new MessagePublishResult(MessageResponse.from(winner), false);
        }

        confirmAndMarkQueued(queue, stored.record());
        // Re-read so the response reflects the state a client would see now.
        MessageRecord reloaded = messageRecordRepository.findById(stored.record().getId())
                .orElse(stored.record());
        return new MessagePublishResult(MessageResponse.from(reloaded), stored.created());
    }

    /**
     * Publishes a batch atomically: capacity is validated up front against
     * the number of genuinely new keys, and either all new messages are
     * stored or none are. Keys duplicated inside one batch are published
     * once. After the commit, every row still waiting for a confirm (new or
     * stuck from an earlier attempt) is handed to the broker.
     */
    public MessageBatchPublishResponse publishBatch(UUID queueId,
                                                    @Valid MessageBatchPublishRequest request,
                                                    String actor) {
        QueueConfiguration queue = requireActiveQueue(queueId);

        BatchStored stored = transactionTemplate.execute(status -> {
            Map<String, MessagePublishRequest> unique = new LinkedHashMap<>();
            for (MessagePublishRequest item : request.messages()) {
                unique.putIfAbsent(item.idempotencyKey(), item);
            }

            Map<String, MessageRecord> existingByKey = messageRecordRepository
                    .findByQueueIdAndIdempotencyKeyIn(queueId, unique.keySet()).stream()
                    .collect(Collectors.toMap(MessageRecord::getIdempotencyKey,
                            r -> r, (a, b) -> a));

            int newCount = unique.size() - existingByKey.size();
            ensureCapacity(queue, newCount);

            List<UUID> ids = new ArrayList<>(unique.size());
            List<MessageRecord> toSend = new ArrayList<>();
            int created = 0;
            for (Map.Entry<String, MessagePublishRequest> entry : unique.entrySet()) {
                MessageRecord existing = existingByKey.get(entry.getKey());
                if (existing != null) {
                    ids.add(existing.getId());
                    if (existing.getState() == MessageState.PUBLISHED) {
                        // Retry of a batch whose earlier send never got confirmed.
                        toSend.add(existing);
                    }
                } else {
                    MessageRecord record = messageRecordRepository.saveAndFlush(new MessageRecord(
                            queue, UUID.randomUUID().toString(), entry.getKey(),
                            entry.getValue().payload(), Instant.now()));
                    ids.add(record.getId());
                    toSend.add(record);
                    created++;
                }
            }

            auditEventRepository.save(new AuditEvent(
                    AuditEvent.AuditAction.MESSAGES_BATCH_PUBLISHED, actor, TARGET_QUEUE, queueId,
                    "Batch published: created=" + created + " existing=" + existingByKey.size(),
                    Instant.now()));
            return new BatchStored(List.copyOf(toSend), created, existingByKey.size(),
                    List.copyOf(ids));
        });

        for (MessageRecord record : stored.toSend()) {
            confirmAndMarkQueued(queue, record);
        }
        return new MessageBatchPublishResponse(stored.created(), stored.existing(), stored.ids());
    }

    /**
     * Hands {@code record} to the broker and, only after the confirm, moves it
     * to {@code QUEUED}. A record already past {@code PUBLISHED} is left alone
     * so replays never duplicate a delivery that is already on its way.
     */
    private void confirmAndMarkQueued(QueueConfiguration queue, MessageRecord record) {
        if (record.getState() == MessageState.PUBLISHED) {
            brokerPublisher.publishConfirmed(queue, record);
            transactionTemplate.executeWithoutResult(status ->
                    messageRecordRepository.markQueuedIfPublished(record.getId(), Instant.now()));
        }
    }

    /**
     * Lists a queue's messages, newest first, with optional state filter and
     * case-insensitive search across broker id, idempotency key, and payload.
     */
    @Transactional(readOnly = true)
    public PageResponse<MessageResponse> listMessages(UUID queueId, String state, String search,
                                                      Pageable pageable) {
        requireQueue(queueId);
        MessageState stateFilter = parseStateFilter(state);
        String searchFilter = (search == null || search.isBlank()) ? null : search.trim();
        Specification<MessageRecord> spec = (root, query, cb) -> {
            List<Predicate> predicates = new ArrayList<>();
            predicates.add(cb.equal(root.get("queue").get("id"), queueId));
            if (stateFilter != null) {
                predicates.add(cb.equal(root.get("state"), stateFilter));
            }
            if (searchFilter != null) {
                String pattern = "%" + searchFilter.toLowerCase() + "%";
                predicates.add(cb.or(
                        cb.like(cb.lower(root.get("brokerMessageId")), pattern),
                        cb.like(cb.lower(root.get("idempotencyKey")), pattern),
                        cb.like(cb.lower(root.get("payload")), pattern)));
            }
            return cb.and(predicates.toArray(new Predicate[0]));
        };
        Pageable sorted = pageable.getSort().isSorted()
                ? pageable
                : PageRequest.of(pageable.getPageNumber(), pageable.getPageSize(),
                        Sort.by(Sort.Order.desc("publishedAt"), Sort.Order.asc("id")));
        return PageResponse.from(
                messageRecordRepository.findAll(spec, sorted).map(MessageResponse::from));
    }

    /**
     * Purges the queue's backlog: first the broker's work queue (so a broker
     * outage aborts with 503 before any row is touched), then every pending
     * message that is not currently in flight ({@link MessageState#PURGEABLE})
     * in one statement — leaving acknowledged, dead-lettered, expired, and
     * processing rows alone. Returns the number of removed rows; a no-op
     * purge is legal and is not audited.
     */
    @Transactional
    public MessagePurgeResponse purgeMessages(UUID queueId, String actor) {
        QueueConfiguration queue = requireQueue(queueId);
        brokerTopology.purge(queue.getName());
        int purged = messageRecordRepository.deleteByQueueIdAndStateIn(
                queueId, MessageState.PURGEABLE);
        if (purged > 0) {
            auditEventRepository.save(new AuditEvent(
                    AuditEvent.AuditAction.MESSAGE_PURGED, actor, TARGET_QUEUE, queueId,
                    "Purged " + purged + " message(s)", Instant.now()));
        }
        return new MessagePurgeResponse(purged);
    }

    /** Fetches one message, guaranteed to belong to the given queue. */
    @Transactional(readOnly = true)
    public MessageResponse getMessage(UUID queueId, UUID messageId) {        requireQueue(queueId);
        MessageRecord message = messageRecordRepository.findById(messageId)
                .filter(m -> m.getQueue().getId().equals(queueId))
                .orElseThrow(() -> new NotFoundException(
                        "Message " + messageId + " was not found in queue " + queueId));
        return MessageResponse.from(message);
    }

    private QueueConfiguration requireActiveQueue(UUID queueId) {
        QueueConfiguration queue = requireQueue(queueId);
        if (queue.getStatus() != QueueStatus.ACTIVE) {
            throw new ConflictException(
                    "Cannot publish to queue '" + queue.getName() + "' in status " + queue.getStatus());
        }
        return queue;
    }

    private QueueConfiguration requireQueue(UUID queueId) {
        return queueRepository.findById(queueId)
                .orElseThrow(() -> new NotFoundException("Queue " + queueId + " was not found"));
    }

    private MessageState parseStateFilter(String state) {
        if (state == null || state.isBlank()) {
            return null;
        }
        try {
            return MessageState.valueOf(state.toUpperCase());
        } catch (IllegalArgumentException ex) {
            throw new InvalidRequestException("Unknown state '" + state
                    + "'; expected one of " + String.join(", ",
                            java.util.Arrays.stream(MessageState.values())
                                    .map(Enum::name).toList()));
        }
    }

    /** Capacity counts pending messages only; finished messages do not fill the queue. */
    private void ensureCapacity(QueueConfiguration queue, int additional) {
        Integer maxCapacity = queue.getMaxCapacity();
        if (maxCapacity == null) {
            return;
        }
        long pending = messageRecordRepository.countByQueueIdAndStateIn(
                queue.getId(), MessageState.PENDING);
        if (pending + additional > maxCapacity) {
            throw new ConflictException("Queue '" + queue.getName() + "' is at capacity ("
                    + maxCapacity + "); " + pending + " pending message(s)");
        }
    }

    /** Outcome of the insert transaction: the stored row and whether it was new. */
    private record Stored(MessageRecord record, boolean created) {
    }

    /** Rows to hand to the broker plus the counts reported to the client. */
    private record BatchStored(List<MessageRecord> toSend, int created, int existing,
                               List<UUID> ids) {
    }
}
