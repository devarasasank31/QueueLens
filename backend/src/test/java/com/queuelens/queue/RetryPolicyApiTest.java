package com.queuelens.queue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.queuelens.AbstractIntegrationTest;
import com.queuelens.history.AuditEvent;
import com.queuelens.history.AuditEventRepository;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

/**
 * Retry policy API: configure, read back, validate, and remove the policy
 * attached to a queue, with audit entries for every accepted mutation and
 * 404s everywhere the policy (or queue) does not exist.
 */
@AutoConfigureMockMvc
class RetryPolicyApiTest extends AbstractIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private QueueConfigurationRepository queueRepository;

    @Autowired
    private RetryPolicyRepository retryPolicyRepository;

    @Autowired
    private AuditEventRepository auditEventRepository;

    @BeforeEach
    void isolateQueues() {
        // retry_policy rows cascade with their queue (V1 ON DELETE CASCADE).
        queueRepository.deleteAll();
    }

    @Test
    void getWithoutConfiguredPolicyReturns404() throws Exception {
        UUID queueId = createQueue("rp-none");

        mockMvc.perform(get("/api/queues/{id}/retry-policy", queueId))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }

    @Test
    void upsertCreatesThenReplacesTheSinglePolicyAndAudits() throws Exception {
        UUID queueId = createQueue("rp-upsert");

        mockMvc.perform(put("/api/queues/{id}/retry-policy", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(policyJson(3, "EXPONENTIAL", 1000, 60000, 2.0)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.queueId").value(queueId.toString()))
                .andExpect(jsonPath("$.queueName").value("rp-upsert"))
                .andExpect(jsonPath("$.maxAttempts").value(3))
                .andExpect(jsonPath("$.backoffStrategy").value("EXPONENTIAL"))
                .andExpect(jsonPath("$.initialBackoffMs").value(1000))
                .andExpect(jsonPath("$.maxBackoffMs").value(60000))
                .andExpect(jsonPath("$.multiplier").value(2.0))
                .andExpect(jsonPath("$.firstRetryAt").doesNotExist());

        // Replace, not append: one policy row per queue after two writes.
        mockMvc.perform(put("/api/queues/{id}/retry-policy", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(policyJson(5, "FIXED", 250, 250, 1.0)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.maxAttempts").value(5))
                .andExpect(jsonPath("$.backoffStrategy").value("FIXED"));

        mockMvc.perform(get("/api/queues/{id}/retry-policy", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.maxAttempts").value(5))
                .andExpect(jsonPath("$.initialBackoffMs").value(250));

        assertThat(retryPolicyRepository.findByQueue(queueId)).isPresent();
        assertThat(retryPolicyRepository.count()).isEqualTo(1);

        List<AuditEvent> policyAudit = retryPolicyAuditFor(queueId);
        assertThat(policyAudit).hasSize(2);
        assertThat(policyAudit).allSatisfy(event ->
                assertThat(event.getAction()).isEqualTo(AuditEvent.AuditAction.RETRY_POLICY_UPDATED));
        assertThat(policyAudit).extracting(AuditEvent::getDetail)
                .anyMatch(details -> details.contains("Created"))
                .anyMatch(details -> details.contains("Updated"));
    }

    @Test
    void inconsistentOrOutOfRangePolicyReturns400() throws Exception {
        UUID queueId = createQueue("rp-invalid");

        // Cross-field rule bean validation cannot express: max < initial.
        mockMvc.perform(put("/api/queues/{id}/retry-policy", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(policyJson(3, "EXPONENTIAL", 5000, 1000, 2.0)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("INVALID_REQUEST"));

        // Field bound mirroring the V1 check constraint (max_attempts <= 20).
        mockMvc.perform(put("/api/queues/{id}/retry-policy", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(policyJson(21, "FIXED", 100, 100, 1.0)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_FAILED"));

        // Nothing was persisted or audited by either rejected write.
        assertThat(retryPolicyRepository.findByQueue(queueId)).isEmpty();
        assertThat(retryPolicyAuditFor(queueId)).isEmpty();
    }

    @Test
    void deleteRemovesPolicyAndReportsNotFoundAfterwards() throws Exception {
        UUID queueId = createQueue("rp-delete");
        mockMvc.perform(put("/api/queues/{id}/retry-policy", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(policyJson(2, "FIXED", 100, 100, 1.0)))
                .andExpect(status().isOk());

        mockMvc.perform(delete("/api/queues/{id}/retry-policy", queueId)
                        .header("X-Actor", "operator-1"))
                .andExpect(status().isNoContent());

        mockMvc.perform(get("/api/queues/{id}/retry-policy", queueId))
                .andExpect(status().isNotFound());
        mockMvc.perform(delete("/api/queues/{id}/retry-policy", queueId))
                .andExpect(status().isNotFound());

        assertThat(retryPolicyRepository.findByQueue(queueId)).isEmpty();
        List<AuditEvent> policyAudit = retryPolicyAuditFor(queueId);
        assertThat(policyAudit).hasSize(2);
        assertThat(policyAudit).extracting(AuditEvent::getAction)
                .containsExactlyInAnyOrder(AuditEvent.AuditAction.RETRY_POLICY_UPDATED,
                        AuditEvent.AuditAction.RETRY_POLICY_REMOVED);
        AuditEvent removed = policyAudit.stream()
                .filter(event -> event.getAction() == AuditEvent.AuditAction.RETRY_POLICY_REMOVED)
                .findFirst().orElseThrow();
        assertThat(removed.getActor()).isEqualTo("operator-1");
    }

    @Test
    void everyOperationOnAnUnknownQueueReturns404() throws Exception {
        UUID missing = UUID.randomUUID();

        mockMvc.perform(get("/api/queues/{id}/retry-policy", missing))
                .andExpect(status().isNotFound());
        mockMvc.perform(put("/api/queues/{id}/retry-policy", missing)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(policyJson(3, "FIXED", 100, 100, 1.0)))
                .andExpect(status().isNotFound());
        mockMvc.perform(delete("/api/queues/{id}/retry-policy", missing))
                .andExpect(status().isNotFound());
    }

    @Test
    void policyRowsAreRemovedWithTheirQueue() throws Exception {
        UUID queueId = createQueue("rp-cascade");
        mockMvc.perform(put("/api/queues/{id}/retry-policy", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(policyJson(3, "FIXED", 100, 100, 1.0)))
                .andExpect(status().isOk());
        assertThat(retryPolicyRepository.findByQueue(queueId)).isPresent();

        mockMvc.perform(delete("/api/queues/{id}", queueId))
                .andExpect(status().isNoContent());

        assertThat(retryPolicyRepository.findByQueue(queueId)).isEmpty();
    }

    // --- helpers ----------------------------------------------------------

    private List<AuditEvent> auditFor(UUID queueId) {
        return auditEventRepository
                .findByTargetTypeAndTargetIdOrderByOccurredAtDesc("QUEUE", queueId);
    }

    /** Audit entries written by this API (the queue itself audits create/delete too). */
    private List<AuditEvent> retryPolicyAuditFor(UUID queueId) {
        return auditFor(queueId).stream()
                .filter(event -> event.getAction() == AuditEvent.AuditAction.RETRY_POLICY_UPDATED
                        || event.getAction() == AuditEvent.AuditAction.RETRY_POLICY_REMOVED)
                .toList();
    }

    private String policyJson(int maxAttempts, String strategy, long initialMs, long maxMs,
                              double multiplier) {
        return "{\"maxAttempts\":" + maxAttempts
                + ",\"backoffStrategy\":\"" + strategy + "\""
                + ",\"initialBackoffMs\":" + initialMs
                + ",\"maxBackoffMs\":" + maxMs
                + ",\"multiplier\":" + multiplier + "}";
    }

    private UUID createQueue(String name) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"" + name + "\"}"))
                .andExpect(status().isCreated())
                .andReturn();
        return UUID.fromString(objectMapper.readTree(result.getResponse().getContentAsString())
                .get("id").asText());
    }
}
