package com.queuelens.history;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

public interface AuditEventRepository extends JpaRepository<AuditEvent, UUID> {

    Page<AuditEvent> findAllByOrderByOccurredAtDesc(Pageable pageable);

    List<AuditEvent> findTop20ByOrderByOccurredAtDesc();

    List<AuditEvent> findByTargetTypeAndTargetIdOrderByOccurredAtDesc(String targetType, UUID targetId);

    long countByOccurredAtAfter(Instant since);
}
