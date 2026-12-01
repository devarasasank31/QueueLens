package com.queuelens.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.queuelens.AbstractIntegrationTest;
import com.queuelens.history.AuditEvent;
import com.queuelens.history.AuditEventRepository;
import com.queuelens.message.MessageRecordRepository;
import com.queuelens.message.MessageState;
import com.queuelens.queue.QueueConfigurationRepository;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

/**
 * Automatic consumer management ({@code queuelens.consumers.auto-startup=true}):
 * queue create/resume/restore attach consumers without an explicit API call,
 * pause/retire detach them, and the boot bootstrap resumes ACTIVE queues.
 *
 * <p>Runs in its own Spring context because the flag is bound at startup;
 * the default test context keeps it off (see {@link ConsumerLifecycleTest}).
 * Bootstrap coverage invokes the runner directly against a known state
 * instead of restarting the context.</p>
 */
@SpringBootTest(properties = "queuelens.consumers.auto-startup=true")
@AutoConfigureMockMvc
class ConsumerAutoStartTest extends AbstractIntegrationTest {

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
    private ConsumerBootstrap consumerBootstrap;

    @Autowired
    private AuditEventRepository auditEventRepository;

    @BeforeEach
    void isolateQueues() {
        consumerRuntime.stopAll();
        messageRecordRepository.deleteAll();
        consumerInstanceRepository.deleteAll();
        queueRepository.deleteAll();
    }

    @Test
    void creatingQueueStartsConsumerAutomatically() throws Exception {
        assertThat(consumerService.isAutoStartup()).isTrue();

        UUID queueId = createQueue("as-create");

        mockMvc.perform(get("/api/queues/{id}/consumer", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(true))
                .andExpect(jsonPath("$.state").value("RUNNING"));
        assertThat(auditEvents(queueId, AuditEvent.AuditAction.CONSUMER_STARTED))
                .singleElement()
                .extracting(AuditEvent::getActor)
                .isEqualTo("system");

        // the automatically attached container consumes for real
        publish(queueId, "as1", "{}");
        awaitState(queueId, MessageState.ACKNOWLEDGED, 1);
    }

    @Test
    void pauseAndResumeToggleConsumerAutomatically() throws Exception {
        UUID queueId = createQueue("as-toggle");
        assertThat(consumerRuntime.isRunning(queueId)).isTrue();

        mockMvc.perform(post("/api/queues/{id}/pause", queueId))
                .andExpect(status().isOk());
        assertThat(consumerRuntime.isRunning(queueId)).isFalse();
        assertThat(auditEvents(queueId, AuditEvent.AuditAction.CONSUMER_STOPPED))
                .hasSize(1);

        mockMvc.perform(post("/api/queues/{id}/resume", queueId))
                .andExpect(status().isOk());
        mockMvc.perform(get("/api/queues/{id}/consumer", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(true));
        assertThat(auditEvents(queueId, AuditEvent.AuditAction.CONSUMER_STARTED))
                .hasSize(2);
    }

    @Test
    void retireAndRestoreToggleConsumerAutomatically() throws Exception {
        UUID queueId = createQueue("as-retire");
        assertThat(consumerRuntime.isRunning(queueId)).isTrue();

        mockMvc.perform(post("/api/queues/{id}/retire", queueId))
                .andExpect(status().isOk());
        assertThat(consumerRuntime.isRunning(queueId)).isFalse();

        mockMvc.perform(post("/api/queues/{id}/restore", queueId))
                .andExpect(status().isOk());
        mockMvc.perform(get("/api/queues/{id}/consumer", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.running").value(true));
        assertThat(auditEvents(queueId, AuditEvent.AuditAction.CONSUMER_STARTED))
                .hasSize(2);
    }

    @Test
    void bootstrapStartsConsumersForActiveQueuesOnly() throws Exception {
        UUID activeId = createQueue("as-active");
        UUID pausedId = createQueue("as-paused");
        mockMvc.perform(post("/api/queues/{id}/pause", pausedId))
                .andExpect(status().isOk());
        assertThat(consumerRuntime.isRunning(activeId)).isTrue();
        assertThat(consumerRuntime.isRunning(pausedId)).isFalse();

        // simulate a fresh boot: no containers, then run the bootstrap
        consumerRuntime.stopAll();
        assertThat(consumerRuntime.isRunning(activeId)).isFalse();
        consumerBootstrap.run(null);

        assertThat(consumerRuntime.isRunning(activeId)).isTrue();
        assertThat(consumerRuntime.isRunning(pausedId)).isFalse();
        // create(1) + bootstrap(1) for the ACTIVE queue; the paused queue was
        // never restarted
        assertThat(auditEvents(activeId, AuditEvent.AuditAction.CONSUMER_STARTED))
                .hasSize(2);
        assertThat(auditEvents(pausedId, AuditEvent.AuditAction.CONSUMER_STARTED))
                .hasSize(1);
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

    private void publish(UUID queueId, String key, String payload) throws Exception {
        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"" + key + "\",\"payload\":\""
                                + payload.replace("\"", "\\\"") + "\"}"))
                .andExpect(status().isCreated());
    }

    private UUID createQueue(String name) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"" + name + "\"}"))
                .andExpect(status().isCreated())
                .andReturn();
        JsonNode node = objectMapper.readTree(result.getResponse().getContentAsString());
        return UUID.fromString(node.get("id").asText());
    }
}
