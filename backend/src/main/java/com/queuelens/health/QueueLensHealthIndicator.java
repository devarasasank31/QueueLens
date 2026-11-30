package com.queuelens.health;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

import com.queuelens.queue.QueueConfigurationRepository;
import com.queuelens.queue.QueueStatus;

/**
 * Composite application health: broker connectivity (delegated to Spring's
 * Rabbit health indicator), Flyway/migration state, and queue registry
 * summary. Exposed at {@code /actuator/health} under {@code queuelens}.
 */
@Component("queuelens")
public class QueueLensHealthIndicator implements HealthIndicator {

    private final QueueConfigurationRepository queues;
    private final MigrationStateProvider migrationState;

    public QueueLensHealthIndicator(QueueConfigurationRepository queues,
                                    MigrationStateProvider migrationState) {
        this.queues = queues;
        this.migrationState = migrationState;
    }

    @Override
    public Health health() {
        Map<String, Object> details = new LinkedHashMap<>();
        details.put("migrations", migrationState.describe());
        try {
            long active = queues.countByStatus(QueueStatus.ACTIVE);
            long paused = queues.countByStatus(QueueStatus.PAUSED);
            details.put("queues", Map.of("active", active, "paused", paused, "total", active + paused));
            details.put("checkedAt", Instant.now().toString());
        } catch (Exception ex) {
            return Health.down()
                    .withDetails(details)
                    .withDetail("database", "unreachable: " + ex.getMessage())
                    .build();
        }
        return Health.up().withDetails(details).build();
    }

    /** Isolates Flyway introspection so this indicator stays testable. */
    public interface MigrationStateProvider {
        Map<String, Object> describe();
    }
}
