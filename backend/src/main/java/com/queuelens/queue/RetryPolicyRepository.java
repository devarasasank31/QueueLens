package com.queuelens.queue;

import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface RetryPolicyRepository extends JpaRepository<RetryPolicy, UUID> {

    /**
     * Explicit join path: {@code RetryPolicy} exposes a {@code getQueueId()}
     * convenience getter that is not a persistent attribute, so derived
     * {@code findByQueueId} cannot resolve it.
     */
    @Query("select p from RetryPolicy p where p.queue.id = :queueId")
    Optional<RetryPolicy> findByQueue(@Param("queueId") UUID queueId);
}
