package com.queuelens.health;

import java.util.LinkedHashMap;
import java.util.Map;

import org.springframework.boot.actuate.health.CompositeHealth;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthComponent;
import org.springframework.boot.actuate.health.HealthEndpoint;
import org.springframework.boot.actuate.health.Status;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Lightweight application health at {@code /api/health} — used by the frontend
 * which may not be allowed to reach {@code /actuator} directly.
 *
 * <p>Returns 200 when the aggregate status is UP, 503 otherwise. Details mirror
 * the actuator health component so operators see which subsystem is down.</p>
 */
@RestController
@RequestMapping("/api/health")
public class HealthController {

    private final HealthEndpoint healthEndpoint;

    public HealthController(HealthEndpoint healthEndpoint) {
        this.healthEndpoint = healthEndpoint;
    }

    @GetMapping
    public ResponseEntity<Map<String, Object>> health() {
        HealthComponent component = healthEndpoint.health();
        Status status = component.getStatus();
        Map<String, Object> details = switch (component) {
            case Health health -> health.getDetails();
            case CompositeHealth composite -> flatten(composite);
            default -> Map.of("component", component.getClass().getSimpleName());
        };
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", status.getCode());
        body.put("details", details);
        boolean up = status.equals(Status.UP);
        return ResponseEntity.status(up ? 200 : 503).body(body);
    }

    /** Flattens top-level component statuses, e.g. {db: UP, rabbit: DOWN}. */
    private static Map<String, Object> flatten(CompositeHealth composite) {
        Map<String, Object> flat = new LinkedHashMap<>();
        composite.getComponents().forEach((name, child) -> flat.put(name, child.getStatus().getCode()));
        return flat;
    }
}
