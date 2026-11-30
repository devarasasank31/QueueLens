package com.queuelens.metrics;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface MetricSnapshotRepository extends JpaRepository<MetricSnapshot, UUID> {

    List<MetricSnapshot> findByScopeAndCapturedAtGreaterThanEqualOrderByCapturedAtAsc(
            MetricSnapshot.MetricScope scope, Instant since);

    List<MetricSnapshot> findByScopeAndScopeIdAndCapturedAtGreaterThanEqualOrderByCapturedAtAsc(
            MetricSnapshot.MetricScope scope, UUID scopeId, Instant since);

    @Query("select m from MetricSnapshot m where m.capturedAt < :cutoff order by m.capturedAt asc")
    List<MetricSnapshot> findExpired(@Param("cutoff") Instant cutoff);

    @Modifying
    @Query("delete from MetricSnapshot m where m.capturedAt < :cutoff")
    int deleteExpiredBefore(@Param("cutoff") Instant cutoff);
}
