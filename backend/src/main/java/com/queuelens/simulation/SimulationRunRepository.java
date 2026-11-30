package com.queuelens.simulation;

import java.util.List;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;

public interface SimulationRunRepository extends JpaRepository<SimulationRun, UUID> {

    List<SimulationRun> findAllByOrderByCreatedAtDesc();

    List<SimulationRun> findByStatus(SimulationStatus status);

    long countByStatus(SimulationStatus status);
}
