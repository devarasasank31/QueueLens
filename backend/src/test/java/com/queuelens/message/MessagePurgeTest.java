package com.queuelens.message;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.queuelens.AbstractIntegrationTest;
import com.queuelens.history.AuditEvent;
import com.queuelens.history.AuditEventRepository;
import com.queuelens.queue.QueueConfigurationRepository;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

/**
 * Backlog purge: removes pending messages in one statement while keeping
 * finished and in-flight rows, with audit and stats cross-checks.
 */
@AutoConfigureMockMvc
class MessagePurgeTest extends AbstractIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private QueueConfigurationRepository queueRepository;

    @Autowired
    private MessageRecordRepository messageRecordRepository;

    @Autowired
    private AuditEventRepository auditEventRepository;

    @BeforeEach
    void resetQueueState() {
        messageRecordRepository.deleteAll();
        queueRepository.deleteAll();
    }

    @Test
    void purgeRemovesBacklogButKeepsFinishedAndInFlightMessages() throws Exception {
        UUID queueId = createQueue("purge-mixed");
        for (int i = 1; i <= 6; i++) {
            publish(queueId, "p" + i);
        }
        List<MessageRecord> messages = messageRecordRepository
                .findByQueueId(queueId, PageRequest.of(0, 20)).getContent();

        MessageRecord acked = byKey(messages, "p1");
        acked.setState(MessageState.ACKNOWLEDGED);
        acked.setAcknowledgedAt(Instant.now());
        MessageRecord deadLettered = byKey(messages, "p2");
        deadLettered.setState(MessageState.DEAD_LETTERED);
        MessageRecord inFlight = byKey(messages, "p3");
        inFlight.setState(MessageState.PROCESSING);
        MessageRecord expired = byKey(messages, "p4");
        expired.setState(MessageState.EXPIRED);
        messageRecordRepository.saveAll(List.of(acked, deadLettered, inFlight, expired));
        String purgedId = byKey(messages, "p5").getId().toString();

        mockMvc.perform(delete("/api/queues/{id}/messages", queueId)
                        .header("X-Actor", "frank"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.purged").value(2));

        // p1, p2, p3, p4 survive; p5 and p6 are gone
        org.assertj.core.api.Assertions.assertThat(messageRecordRepository.countByQueueId(queueId))
                .isEqualTo(4);
        mockMvc.perform(get("/api/queues/{id}/messages/{messageId}", queueId, purgedId))
                .andExpect(status().isNotFound());

        // stats agree with what purge left behind
        mockMvc.perform(get("/api/queues/{id}/stats", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalMessages").value(4))
                .andExpect(jsonPath("$.messagesByState.ACKNOWLEDGED").value(1))
                .andExpect(jsonPath("$.messagesByState.DEAD_LETTERED").value(1))
                .andExpect(jsonPath("$.messagesByState.PROCESSING").value(1))
                .andExpect(jsonPath("$.messagesByState.EXPIRED").value(1))
                .andExpect(jsonPath("$.backlogDepth").value(1));

        List<AuditEvent> events = auditEvents(queueId);
        org.assertj.core.api.Assertions.assertThat(events)
                .filteredOn(e -> e.getAction() == AuditEvent.AuditAction.MESSAGE_PURGED)
                .singleElement()
                .extracting(AuditEvent::getDetail, AuditEvent::getActor)
                .containsExactly("Purged 2 message(s)", "frank");
    }

    @Test
    void purgeOnEmptyQueueReturnsZeroWithoutAuditEntry() throws Exception {
        UUID queueId = createQueue("purge-empty");

        mockMvc.perform(delete("/api/queues/{id}/messages", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.purged").value(0));

        org.assertj.core.api.Assertions.assertThat(auditEvents(queueId))
                .extracting(AuditEvent::getAction)
                .doesNotContain(AuditEvent.AuditAction.MESSAGE_PURGED);
    }

    @Test
    void purgeIsAllowedWhileQueueIsPaused() throws Exception {
        UUID queueId = createQueue("purge-paused");
        publish(queueId, "pause-purge");
        mockMvc.perform(post("/api/queues/{id}/pause", queueId))
                .andExpect(status().isOk());

        mockMvc.perform(delete("/api/queues/{id}/messages", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.purged").value(1));

        org.assertj.core.api.Assertions.assertThat(messageRecordRepository.countByQueueId(queueId))
                .isZero();
    }

    @Test
    void purgeReturns404ForUnknownQueue() throws Exception {
        mockMvc.perform(delete("/api/queues/{id}/messages", UUID.randomUUID()))
                .andExpect(status().isNotFound());
    }

    private List<AuditEvent> auditEvents(UUID queueId) {
        return auditEventRepository.findByTargetTypeAndTargetIdOrderByOccurredAtDesc(
                "QUEUE", queueId);
    }

    private MessageRecord byKey(List<MessageRecord> messages, String key) {
        return messages.stream()
                .filter(m -> m.getIdempotencyKey().equals(key))
                .findFirst()
                .orElseThrow(() -> new AssertionError("no message with key " + key));
    }

    private JsonNode read(MvcResult result) throws Exception {
        return objectMapper.readTree(result.getResponse().getContentAsString());
    }

    private void publish(UUID queueId, String key) throws Exception {
        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"" + key + "\",\"payload\":\"{}\"}"))
                .andExpect(status().isCreated());
    }

    private UUID createQueue(String name) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"" + name + "\"}"))
                .andExpect(status().isCreated())
                .andReturn();
        return UUID.fromString(read(result).get("id").asText());
    }
}
