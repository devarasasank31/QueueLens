package com.queuelens.message;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface ProcessingAttemptRepository extends JpaRepository<ProcessingAttempt, UUID> {

    long countByMessageIdAndOutcome(UUID messageId, ProcessingAttempt.AttemptOutcome outcome);

    List<ProcessingAttempt> findByMessageIdAndOutcome(UUID messageId,
                                                      ProcessingAttempt.AttemptOutcome outcome);

    long countByConsumerIdAndStartedAtAfter(UUID consumerId, Instant since);

    @Query("select a from ProcessingAttempt a where a.message.id = :messageId order by a.attemptNo asc")
    List<ProcessingAttempt> findAttemptsForMessage(@Param("messageId") UUID messageId);
}
