package com.queuelens.deadletter;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

public interface DeadLetterRecordRepository extends JpaRepository<DeadLetterRecord, UUID> {

    Page<DeadLetterRecord> findByQueueIdOrderByFailedAtDesc(UUID queueId, Pageable pageable);

    Page<DeadLetterRecord> findByQueueIdAndStateOrderByFailedAtDesc(UUID queueId,
                                                                   DeadLetterState state,
                                                                   Pageable pageable);

    Optional<DeadLetterRecord> findByBrokerMessageId(String brokerMessageId);

    long countByQueueId(UUID queueId);

    long countByQueueIdAndState(UUID queueId, DeadLetterState state);

    long countByState(DeadLetterState state);

    List<DeadLetterRecord> findTop50ByOrderByFailedAtDesc();
}
