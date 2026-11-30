package com.queuelens.message;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface MessageRecordRepository
        extends JpaRepository<MessageRecord, UUID>, JpaSpecificationExecutor<MessageRecord> {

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

    /** Bulk purge; returns the number of rows removed. */
    @Modifying
    @Query("""
            delete from MessageRecord m
            where m.queue.id = :queueId and m.state in :states
            """)
    int deleteByQueueIdAndStateIn(@Param("queueId") UUID queueId,
                                  @Param("states") Collection<MessageState> states);

    /**
     * Conditional PUBLISHED -> QUEUED transition used after the broker
     * confirms a publish. Returns 1 when this call performed the transition
     * and 0 when the record was already moved (e.g. by a concurrent replay),
     * so the update can never clobber a later state.
     */
    @Modifying
    @Query("""
            update MessageRecord m
            set m.state = com.queuelens.message.MessageState.QUEUED, m.queuedAt = :now
            where m.id = :id and m.state = com.queuelens.message.MessageState.PUBLISHED
            """)
    int markQueuedIfPublished(@Param("id") UUID id, @Param("now") Instant now);

    @Query("""
            select min(m.publishedAt) from MessageRecord m
            where m.queue.id = :queueId and m.state in :states
            """)
    Instant findOldestPublishedAtInStates(@Param("queueId") UUID queueId,
                                          @Param("states") Collection<MessageState> states);

    long countByPublishedAtAfter(Instant since);

    long countByAcknowledgedAtAfter(Instant since);

    long countByStateAndAcknowledgedAtAfter(MessageState state, Instant since);

    List<MessageRecord> findByQueueIdAndStateOrderByPublishedAtAsc(UUID queueId, MessageState state);
}
