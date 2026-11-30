package com.queuelens.queue;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface QueueConfigurationRepository
        extends JpaRepository<QueueConfiguration, UUID>, JpaSpecificationExecutor<QueueConfiguration> {

    Optional<QueueConfiguration> findByName(String name);

    boolean existsByName(String name);

    boolean existsByNameAndIdNot(String name, UUID id);

    List<QueueConfiguration> findAllByOrderByCreatedAtDesc();

    List<QueueConfiguration> findByStatusIn(Collection<QueueStatus> statuses);

    @Query("select q from QueueConfiguration q left join fetch q.retryPolicy where q.id = :id")
    Optional<QueueConfiguration> findByIdWithRetryPolicy(@Param("id") UUID id);

    @Query("select q from QueueConfiguration q left join fetch q.retryPolicy where q.name = :name")
    Optional<QueueConfiguration> findByNameWithRetryPolicy(@Param("name") String name);

    long countByStatus(QueueStatus status);
}
