package com.queuelens.queue;

import com.queuelens.common.PageResponse;
import com.queuelens.exception.ConflictException;
import com.queuelens.exception.InvalidRequestException;
import com.queuelens.exception.NotFoundException;
import com.queuelens.message.MessageRecordRepository;
import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Business logic for queue configuration CRUD operations.
 */
@Service
public class QueueService {

    private final QueueConfigurationRepository queueRepository;
    private final MessageRecordRepository messageRecordRepository;

    public QueueService(QueueConfigurationRepository queueRepository,
                        MessageRecordRepository messageRecordRepository) {
        this.queueRepository = queueRepository;
        this.messageRecordRepository = messageRecordRepository;
    }

    @Transactional
    public QueueResponse create(@Valid QueueCreateRequest request) {
        if (queueRepository.existsByName(request.name())) {
            throw new ConflictException("A queue named '" + request.name() + "' already exists");
        }
        QueueConfiguration queue = new QueueConfiguration(request.name(), request.description());
        queue.setStatus(QueueStatus.ACTIVE);
        if (request.prefetchCount() != null) {
            queue.setPrefetchCount(request.prefetchCount());
        }
        if (request.consumerConcurrency() != null) {
            queue.setConsumerConcurrency(request.consumerConcurrency());
        }
        if (request.processingDelayMs() != null) {
            queue.setProcessingDelayMs(request.processingDelayMs());
        }
        queue.setMessageTtlMs(request.messageTtlMs());
        queue.setMaxCapacity(request.maxCapacity());
        if (request.deadLetterEnabled() != null) {
            queue.setDeadLetterEnabled(request.deadLetterEnabled());
        }
        return QueueResponse.from(queueRepository.save(queue));
    }

    @Transactional(readOnly = true)
    public QueueResponse get(UUID id) {
        return QueueResponse.from(findOrThrow(id));
    }

    @Transactional(readOnly = true)
    public PageResponse<QueueResponse> list(String search, String status, Pageable pageable) {
        Specification<QueueConfiguration> spec = Specification.where(null);
        if (search != null && !search.isBlank()) {
            String pattern = "%" + search.toLowerCase() + "%";
            spec = spec.and((root, query, cb) -> cb.or(
                    cb.like(cb.lower(root.get("name")), pattern),
                    cb.like(cb.lower(root.get("description")), pattern)));
        }
        if (status != null && !status.isBlank()) {
            QueueStatus parsed;
            try {
                parsed = QueueStatus.valueOf(status.toUpperCase());
            } catch (IllegalArgumentException ex) {
                throw new InvalidRequestException(
                        "Unknown status '" + status + "'; expected one of ACTIVE, PAUSED, DELETED");
            }
            spec = spec.and((root, query, cb) -> cb.equal(root.get("status"), parsed));
        }
        Page<QueueConfiguration> page = queueRepository.findAll(spec, pageable);
        return PageResponse.from(page.map(QueueResponse::from));
    }

    @Transactional
    public QueueResponse update(UUID id, @Valid QueueUpdateRequest request) {
        QueueConfiguration queue = findOrThrow(id);
        if (request.description() != null) {
            queue.setDescription(request.description());
        }
        if (request.prefetchCount() != null) {
            queue.setPrefetchCount(request.prefetchCount());
        }
        if (request.consumerConcurrency() != null) {
            queue.setConsumerConcurrency(request.consumerConcurrency());
        }
        if (request.processingDelayMs() != null) {
            queue.setProcessingDelayMs(request.processingDelayMs());
        }
        if (request.messageTtlMs() != null) {
            queue.setMessageTtlMs(request.messageTtlMs());
        }
        if (request.maxCapacity() != null) {
            queue.setMaxCapacity(request.maxCapacity());
        }
        if (request.deadLetterEnabled() != null) {
            queue.setDeadLetterEnabled(request.deadLetterEnabled());
        }
        return QueueResponse.from(queueRepository.save(queue));
    }

    /**
     * Physically removes a queue. Refused while messages still reference it so
     * the foreign key cannot turn into a 500.
     */
    @Transactional
    public void delete(UUID id) {
        QueueConfiguration queue = findOrThrow(id);
        if (messageRecordRepository.countByQueueId(id) > 0) {
            throw new ConflictException(
                    "Queue still contains messages; pause it and wait for the backlog to drain first");
        }
        queueRepository.delete(queue);
    }

    private QueueConfiguration findOrThrow(UUID id) {
        return queueRepository.findById(id)
                .orElseThrow(() -> new NotFoundException("Queue " + id + " was not found"));
    }
}
