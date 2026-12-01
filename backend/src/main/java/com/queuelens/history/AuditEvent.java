package com.queuelens.history;

import java.time.Instant;
import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

import com.queuelens.common.BaseEntity;

/**
 * Append-only audit trail of operator actions (queue changes, replays,
 * consumer starts/stops, simulation lifecycle). Never contains payloads or
 * credentials.
 */
@Entity
@Table(
    name = "audit_event",
    indexes = {
        @Index(name = "idx_audit_occurred", columnList = "occurred_at"),
        @Index(name = "idx_audit_target", columnList = "target_type, target_id")
    }
)
public class AuditEvent extends BaseEntity {

    public enum AuditAction {
        QUEUE_CREATED,
        QUEUE_UPDATED,
        QUEUE_DELETED,
        QUEUE_PAUSED,
        QUEUE_RESUMED,
        QUEUE_RETIRED,
        QUEUE_RESTORED,
        MESSAGE_PUBLISHED,
        MESSAGES_BATCH_PUBLISHED,
        MESSAGE_PURGED,
        CONSUMER_STARTED,
        CONSUMER_STOPPED,
        CONSUMER_RECONFIGURED,
        RETRY_POLICY_UPDATED,
        RETRY_POLICY_REMOVED,
        MESSAGE_DEAD_LETTERED,
        DEAD_LETTER_REPLAYED,
        DEAD_LETTER_DISMISSED,
        SIMULATION_STARTED,
        SIMULATION_STOPPED,
        SIMULATION_COMPLETED,
        AUTH_LOGIN,
        AUTH_FAILED
    }

    @Enumerated(EnumType.STRING)
    @Column(name = "action", nullable = false, length = 40)
    private AuditAction action;

    @Column(name = "actor", nullable = false, length = 120)
    private String actor;

    @Column(name = "target_type", length = 60)
    private String targetType;

    @Column(name = "target_id")
    private UUID targetId;

    @Column(name = "detail", length = 500)
    private String detail;

    @Column(name = "occurred_at", nullable = false)
    private Instant occurredAt;

    protected AuditEvent() {
        // for JPA
    }

    public AuditEvent(AuditAction action, String actor, String targetType, UUID targetId,
                      String detail, Instant occurredAt) {
        this.action = action;
        this.actor = actor;
        this.targetType = targetType;
        this.targetId = targetId;
        this.detail = detail;
        this.occurredAt = occurredAt;
    }

    public AuditAction getAction() {
        return action;
    }

    public String getActor() {
        return actor;
    }

    public String getTargetType() {
        return targetType;
    }

    public UUID getTargetId() {
        return targetId;
    }

    public String getDetail() {
        return detail;
    }

    public Instant getOccurredAt() {
        return occurredAt;
    }
}
