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

    /**
     * Due retries on ACTIVE queues, oldest first — exactly the rows the
     * scheduler may re-publish this tick. Queues that were paused or retired
     * after a message was parked keep their retries until they are active
     * again; the conditional transition below is the second line of defence
     * if the status changes between this query and the re-publish.
     */
    @Query("""
            select m from MessageRecord m join m.queue q
            where m.state = com.queuelens.message.MessageState.RETRY_PENDING
              and m.nextRetryAt <= :now
              and q.status = com.queuelens.queue.QueueStatus.ACTIVE
            order by m.nextRetryAt asc
            """)
    List<MessageRecord> findDueRetries(@Param("now") Instant now, Pageable pageable);

    /**
     * Conditional RETRY_PENDING -> QUEUED transition used after the scheduler
     * confirms a re-publish. Returns 1 only for the call that performed the
     * transition, so a row already consumed (or claimed by a concurrent tick)
     * is never clobbered back to a state it has left — the same guard as
     * {@link #markQueuedIfPublished}.
     */
    @Modifying
    @Query("""
            update MessageRecord m
            set m.state = com.queuelens.message.MessageState.QUEUED,
                m.queuedAt = :now,
                m.nextRetryAt = null
            where m.id = :id
              and m.state = com.queuelens.message.MessageState.RETRY_PENDING
            """)
    int markQueuedIfRetrying(@Param("id") UUID id, @Param("now") Instant now);

    /**
     * Claim taken by a dead-letter replay before its broker send: the source
     * row moves DEAD_LETTERED -&gt; PUBLISHED so the re-published copy can
     * never be handed to a consumer while the row still reads
     * {@code DEAD_LETTERED} — {@code beginAttempt} treats that as a settled
     * duplicate and would ack the copy away. Returns 1 only for the call
     * that performed the claim.
     */
    @Modifying
    @Query("""
            update MessageRecord m
            set m.state = com.queuelens.message.MessageState.PUBLISHED
            where m.id = :id
              and m.state = com.queuelens.message.MessageState.DEAD_LETTERED
            """)
    int markPublishedIfDeadLettered(@Param("id") UUID id);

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
