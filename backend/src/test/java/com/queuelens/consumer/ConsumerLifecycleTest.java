package com.queuelens.consumer;

import static org.assertj.core.api.Assertions.assertThat;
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
import com.queuelens.message.MessageRecord;
import com.queuelens.message.MessageRecordRepository;
import com.queuelens.message.MessageState;
import com.queuelens.queue.QueueConfiguration;
import com.queuelens.queue.QueueConfigurationRepository;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

/**
 * Consumer lifecycle API: explicit start/stop/status with audit trail,
 * gating on queue status, snapshot of the started configuration, and queue
 * transitions (pause/retire/delete) detaching running consumers.
 *
 * <p>Runs with the test profile's {@code auto-startup=false}, so every
 * consumer here is attached on purpose — nothing consumes behind the test's
 * back. Synchronisation uses Awaitility conditions on real state.</p>
 */
@AutoConfigureMockMvc
class ConsumerLifecycleTest extends AbstractIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(15);

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private QueueConfigurationRepository queueRepository;

    @Autowired
    private MessageRecordRepository messageRecordRepository;

    @Autowired
    private ConsumerInstanceRepository consumerInstanceRepository;

    @Autowired
    private ConsumerRuntime consumerRuntime;

    @Autowired
    private ConsumerService consumerService;

    @Autowired
    private AuditEventRepository auditEventRepository;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @BeforeEach
    void isolateQueues() {
        consumerRuntime.stopAll();
        messageRecordRepository.deleteAll();
        consumerInstanceRepository.deleteAll();
        queueRepository.deleteAll();
    }

    @Test
    void startAttachesConsumerAuditsAndBeginsConsuming() throws Exception {
        UUID queueId = createQueue("lc-start", null);

        // never started: running=false, no instance fields in the payload
        mockMvc.perform(get("/api/queues/{id}/consumer", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(false))
                .andExpect(jsonPath("$.state").doesNotExist());

        // the test profile must keep automatic startup off
        assertThat(consumerService.isAutoStartup()).isFalse();

        mockMvc.perform(post("/api/queues/{id}/consumer/start", queueId)
                        .header("X-Actor", "alice"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(true))
                .andExpect(jsonPath("$.state").value("RUNNING"))
                .andExpect(jsonPath("$.name").value("default"))
                .andExpect(jsonPath("$.startedAt").exists());

        List<AuditEvent> started = auditEvents(queueId,
                AuditEvent.AuditAction.CONSUMER_STARTED);
        assertThat(started).singleElement().satisfies(event -> {
            assertThat(event.getActor()).isEqualTo("alice");
            assertThat(event.getDetail()).contains("lc-start");
        });

        mockMvc.perform(get("/api/queues/{id}/stats", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.consumersTotal").value(1))
                .andExpect(jsonPath("$.consumersRunning").value(1));

        // the attached container really consumes
        publish(queueId, "lc1", "{}");
        awaitState(queueId, MessageState.ACKNOWLEDGED, 1);
    }

    @Test
    void repeatedStartsAreIdempotentAndAuditOnce() throws Exception {
        UUID queueId = createQueue("lc-idem", null);

        mockMvc.perform(post("/api/queues/{id}/consumer/start", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(true));
        mockMvc.perform(post("/api/queues/{id}/consumer/start", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(true));

        assertThat(auditEvents(queueId, AuditEvent.AuditAction.CONSUMER_STARTED))
                .hasSize(1);
        mockMvc.perform(get("/api/queues/{id}/stats", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.consumersTotal").value(1))
                .andExpect(jsonPath("$.consumersRunning").value(1));
    }

    @Test
    void startIsRefusedWhileQueueIsNotActive() throws Exception {
        UUID queueId = createQueue("lc-inactive", null);
        mockMvc.perform(post("/api/queues/{id}/pause", queueId))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/queues/{id}/consumer/start", queueId))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("CONFLICT"))
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.containsString("Cannot start consumer")));

        mockMvc.perform(get("/api/queues/{id}/consumer", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(false));
        assertThat(auditEvents(queueId, AuditEvent.AuditAction.CONSUMER_STARTED))
                .isEmpty();
    }

    @Test
    void stopDetachesConsumerAuditsAndLeavesMessagesQueued() throws Exception {
        UUID queueId = createQueue("lc-stop", null);
        mockMvc.perform(post("/api/queues/{id}/consumer/start", queueId))
                .andExpect(status().isOk());
        publish(queueId, "s1", "{}");
        awaitState(queueId, MessageState.ACKNOWLEDGED, 1);

        mockMvc.perform(post("/api/queues/{id}/consumer/stop", queueId)
                        .header("X-Actor", "bob"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(false))
                .andExpect(jsonPath("$.state").value("STOPPED"))
                .andExpect(jsonPath("$.stoppedAt").exists());

        List<AuditEvent> stopped = auditEvents(queueId,
                AuditEvent.AuditAction.CONSUMER_STOPPED);
        assertThat(stopped).singleElement().satisfies(event -> {
            assertThat(event.getActor()).isEqualTo("bob");
            assertThat(event.getDetail()).contains("operator request");
        });

        // with no consumer attached a new publish simply waits
        publish(queueId, "s2", "{}");
        MessageRecord waiting = messageRecordRepository
                .findByQueueIdAndIdempotencyKey(queueId, "s2").orElseThrow();
        assertThat(waiting.getState()).isEqualTo(MessageState.QUEUED);
        assertThat(readyMessages("ql.lc-stop")).isEqualTo(1);

        mockMvc.perform(get("/api/queues/{id}/stats", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.consumersRunning").value(0));
    }

    @Test
    void stopWithoutARunningConsumerSucceedsWithoutAudit() throws Exception {
        UUID queueId = createQueue("lc-nostop", null);

        mockMvc.perform(get("/api/queues/{id}/consumer", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(false));

        mockMvc.perform(post("/api/queues/{id}/consumer/stop", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(false));

        assertThat(auditEvents(queueId, AuditEvent.AuditAction.CONSUMER_STOPPED))
                .isEmpty();
        assertThat(auditEvents(queueId, AuditEvent.AuditAction.CONSUMER_STARTED))
                .isEmpty();
    }

    @Test
    void pauseStopsConsumerAndResumeLeavesRestartToTheOperatorWhenAutoStartDisabled()
            throws Exception {
        UUID queueId = createQueue("lc-tog", null);
        mockMvc.perform(post("/api/queues/{id}/consumer/start", queueId))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/queues/{id}/pause", queueId))
                .andExpect(status().isOk());
        mockMvc.perform(get("/api/queues/{id}/consumer", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(false));
        List<AuditEvent> pausedStops = auditEvents(queueId,
                AuditEvent.AuditAction.CONSUMER_STOPPED);
        assertThat(pausedStops).hasSize(1);
        assertThat(pausedStops.getFirst().getDetail()).contains("queue paused");

        mockMvc.perform(post("/api/queues/{id}/resume", queueId))
                .andExpect(status().isOk());
        // auto-startup is off: resume re-activates the queue, not the consumer
        mockMvc.perform(get("/api/queues/{id}/consumer", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(false));
        assertThat(auditEvents(queueId, AuditEvent.AuditAction.CONSUMER_STARTED))
                .hasSize(1);

        // the operator can still attach it explicitly on the ACTIVE queue
        mockMvc.perform(post("/api/queues/{id}/consumer/start", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(true));
    }

    @Test
    void retireStopsRunningConsumer() throws Exception {
        UUID queueId = createQueue("lc-retire", null);
        mockMvc.perform(post("/api/queues/{id}/consumer/start", queueId))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/queues/{id}/retire", queueId))
                .andExpect(status().isOk());

        mockMvc.perform(get("/api/queues/{id}/consumer", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(false));
        List<AuditEvent> retireStops = auditEvents(queueId,
                AuditEvent.AuditAction.CONSUMER_STOPPED);
        assertThat(retireStops).hasSize(1);
        assertThat(retireStops.getFirst().getDetail()).contains("queue retired");
        assertThat(auditEvents(queueId, AuditEvent.AuditAction.QUEUE_RETIRED))
                .hasSize(1);
    }

    @Test
    void deleteStopsConsumerBeforeRemovingTheQueue() throws Exception {
        UUID queueId = createQueue("lc-del", null);
        mockMvc.perform(post("/api/queues/{id}/consumer/start", queueId))
                .andExpect(status().isOk());

        mockMvc.perform(delete("/api/queues/{id}", queueId))
                .andExpect(status().isNoContent());

        assertThat(consumerRuntime.isRunning(queueId)).isFalse();
        // instance rows go with the queue (FK cascade), and the audit of the
        // stop survives to explain what happened
        assertThat(consumerInstanceRepository.countByQueueId(queueId)).isZero();
        assertThat(auditEvents(queueId, AuditEvent.AuditAction.CONSUMER_STOPPED))
                .hasSize(1);
    }

    @Test
    void consumerApiReturns404ForUnknownQueue() throws Exception {
        UUID unknown = UUID.randomUUID();

        mockMvc.perform(get("/api/queues/{id}/consumer", unknown))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
        mockMvc.perform(post("/api/queues/{id}/consumer/start", unknown))
                .andExpect(status().isNotFound());
        mockMvc.perform(post("/api/queues/{id}/consumer/stop", unknown))
                .andExpect(status().isNotFound());
    }

    @Test
    void startedConsumerSnapshotsQueueConfiguration() throws Exception {
        UUID queueId = createQueue("lc-snap",
                "{\"consumerConcurrency\":3,\"prefetchCount\":7,\"processingDelayMs\":5}");

        mockMvc.perform(post("/api/queues/{id}/consumer/start", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.concurrency").value(3))
                .andExpect(jsonPath("$.prefetchCount").value(7))
                .andExpect(jsonPath("$.processingDelayMs").value(5));

        ConsumerInstance instance =
                consumerInstanceRepository.findByQueueIdAndName(queueId, "default").orElseThrow();
        QueueConfiguration queue = queueRepository.findById(queueId).orElseThrow();
        assertThat(instance.getState()).isEqualTo(ConsumerState.RUNNING);
        assertThat(instance.getConcurrency()).isEqualTo(queue.getConsumerConcurrency());
        assertThat(instance.getPrefetchCount()).isEqualTo(queue.getPrefetchCount());
        assertThat(instance.getProcessingDelayMs()).isEqualTo(queue.getProcessingDelayMs());
    }

    // --- helpers ----------------------------------------------------------

    private List<AuditEvent> auditEvents(UUID queueId, AuditEvent.AuditAction action) {
        return auditEventRepository
                .findByTargetTypeAndTargetIdOrderByOccurredAtDesc("QUEUE", queueId)
                .stream()
                .filter(event -> event.getAction() == action)
                .toList();
    }

    private void awaitState(UUID queueId, MessageState state, int expected) {
        Awaitility.await("messages of queue " + queueId + " in " + state)
                .atMost(TIMEOUT)
                .until(() ->
                        messageRecordRepository.countByQueueIdAndState(queueId, state) == expected);
    }

    private long readyMessages(String brokerQueue) {
        QueueInformation info = amqpAdmin.getQueueInfo(brokerQueue);
        return info == null ? -1 : info.getMessageCount();
    }

    private void publish(UUID queueId, String key, String payload) throws Exception {
        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"" + key + "\",\"payload\":\""
                                + payload.replace("\"", "\\\"") + "\"}"))
                .andExpect(status().isCreated());
    }

    private UUID createQueue(String name, String extraJson) throws Exception {
        String body = extraJson == null
                ? "{\"name\":\"" + name + "\"}"
                : "{\"name\":\"" + name + "\"," + extraJson.substring(1);
        MvcResult result = mockMvc.perform(post("/api/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isCreated())
                .andReturn();
        JsonNode node = objectMapper.readTree(result.getResponse().getContentAsString());
        return UUID.fromString(node.get("id").asText());
    }
}
