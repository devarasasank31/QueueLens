package com.queuelens.config;

import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Application-level configuration bound under the {@code queuelens.*} prefix.
 * Secrets are read from environment variables only.
 */
@ConfigurationProperties(prefix = "queuelens")
public record QueueLensProperties(
        Jwt jwt,
        Cors cors,
        Metrics metrics,
        Simulation simulation,
        Seed seed,
        Consumers consumers
) {
    public QueueLensProperties {
        // Optional so contexts without the key still bind; application.yml
        // documents the default explicitly.
        if (consumers == null) {
            consumers = new Consumers(true);
        }
    }

    public record Jwt(String secret, long tokenTtlMinutes) {
        public Jwt {
            if (secret == null || secret.isBlank()) {
                throw new IllegalStateException("queuelens.jwt.secret must be configured");
            }
            if (tokenTtlMinutes <= 0) {
                throw new IllegalStateException("queuelens.jwt.token-ttl-minutes must be positive");
            }
        }
    }

    public record Cors(List<String> allowedOrigins) {
    }

    public record Metrics(long snapshotIntervalMs, long retentionHours) {
    }

    public record Simulation(int maxConcurrentRuns) {
    }

    public record Seed(boolean enabled) {
    }

    public record Consumers(boolean autoStartup) {
    }
}
