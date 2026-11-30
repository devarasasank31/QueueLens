package com.queuelens.health;

import java.util.LinkedHashMap;
import java.util.Map;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationInfo;
import org.flywaydb.core.api.MigrationInfoService;
import org.springframework.stereotype.Component;

/**
 * Reports Flyway migration state (applied/pending count and current version)
 * for the health endpoint. Read-only introspection, never triggers migrations.
 */
@Component
public class FlywayMigrationStateProvider implements QueueLensHealthIndicator.MigrationStateProvider {

    private final Flyway flyway;

    public FlywayMigrationStateProvider(Flyway flyway) {
        this.flyway = flyway;
    }

    @Override
    public Map<String, Object> describe() {
        MigrationInfoService info = flyway.info();
        MigrationInfo current = info.current();
        Map<String, Object> state = new LinkedHashMap<>();
        state.put("applied", info.applied().length);
        state.put("pending", info.pending().length);
        state.put("currentVersion", current == null ? null : current.getVersion().toString());
        state.put("currentDescription", current == null ? null : current.getDescription());
        return state;
    }
}
