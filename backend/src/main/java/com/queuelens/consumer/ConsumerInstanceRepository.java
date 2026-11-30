package com.queuelens.consumer;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface ConsumerInstanceRepository extends JpaRepository<ConsumerInstance, UUID> {

    List<ConsumerInstance> findByQueueIdOrderByCreatedAtAsc(UUID queueId);

    Optional<ConsumerInstance> findByQueueIdAndName(UUID queueId, String name);

    long countByState(ConsumerState state);

    long countByQueueId(UUID queueId);

    long countByQueueIdAndState(UUID queueId, ConsumerState state);

    @Query("select c from ConsumerInstance c where c.state = :state and c.queue.id = :queueId")
    List<ConsumerInstance> findActiveByQueue(@Param("queueId") UUID queueId,
                                             @Param("state") ConsumerState state);
}
