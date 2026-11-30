package com.queuelens.message;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface MessageRecordRepository extends JpaRepository<MessageRecord, UUID> {

    Optional<MessageRecord> findByBrokerMessageId(String brokerMessageId);

    Optional<MessageRecord> findByQueueIdAndIdempotencyKey(UUID queueId, String idempotencyKey);

    List<MessageRecord> findByQueueIdAndIdempotencyKeyIn(UUID queueId, Collection<String> idempotencyKeys);

    boolean existsByQueueIdAndIdempotencyKey(UUID queueId, String idempotencyKey);

    Page<MessageRecord> findByQueueId(UUID queueId, Pageable pageable);

    Page<MessageRecord> findByQueueIdAndState(UUID queueId, MessageState state, Pageable pageable);

    long countByQueueId(UUID queueId);

    long countByQueueIdAndState(UUID queueId, MessageState state);

    long countByState(MessageState state);

    long countByQueueIdAndStateIn(UUID queueId, Collection<MessageState> states);

    long countByQueueIdAndAcknowledgedAtAfter(UUID queueId, Instant since);

    /** One row per state present for the queue: {@code [state, count]}. */
    @Query("select m.state, count(m) from MessageRecord m where m.queue.id = :queueId group by m.state")
    List<Object[]> countGroupedByState(@Param("queueId") UUID queueId);

    @Query("""
            select min(m.publishedAt) from MessageRecord m
            where m.queue.id = :queueId and m.state in :states
            """)
    Instant findOldestPublishedAtInStates(@Param("queueId") UUID queueId,
                                          @Param("states") Collection<MessageState> states);

    long countByPublishedAtAfter(Instant since);

    long countByAcknowledgedAtAfter(Instant since);

    long countByStateAndAcknowledgedAtAfter(MessageState state, Instant since);

    @Query("""
            select m from MessageRecord m
            where m.queue.id = :queueId
              and (:state is null or m.state = :state)
              and (:search is null
                   or lower(m.brokerMessageId) like lower(concat('%', :search, '%'))
                   or lower(m.idempotencyKey) like lower(concat('%', :search, '%'))
                   or lower(m.payload) like lower(concat('%', :search, '%')))
            """)
    Page<MessageRecord> search(@Param("queueId") UUID queueId,
                               @Param("state") MessageState state,
                               @Param("search") String search,
                               Pageable pageable);

    @Query("""
            select m from MessageRecord m
            where (:state is null or m.state = :state)
              and (:search is null
                   or lower(m.brokerMessageId) like lower(concat('%', :search, '%'))
                   or lower(m.idempotencyKey) like lower(concat('%', :search, '%'))
                   or lower(m.payload) like lower(concat('%', :search, '%')))
            """)
    Page<MessageRecord> searchAll(@Param("state") MessageState state,
                                  @Param("search") String search,
                                  Pageable pageable);

    List<MessageRecord> findByQueueIdAndStateOrderByPublishedAtAsc(UUID queueId, MessageState state);
}
