package com.queuelens.queue;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.queuelens.AbstractIntegrationTest;
import com.queuelens.consumer.ConsumerInstance;
import com.queuelens.consumer.ConsumerInstanceRepository;
import com.queuelens.deadletter.DeadLetterRecord;
import com.queuelens.deadletter.DeadLetterRecordRepository;
import com.queuelens.message.MessageRecord;
import com.queuelens.message.MessageRecordRepository;
import com.queuelens.message.MessageState;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

/**
 * Queue statistics endpoint: verifies every number against rows inserted
 * directly through the repositories (no mocked counts).
 */
@AutoConfigureMockMvc
class QueueStatsTest extends AbstractIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private QueueConfigurationRepository queueRepository;

    @Autowired
    private MessageRecordRepository messageRecordRepository;

    @Autowired
    private DeadLetterRecordRepository deadLetterRecordRepository;

    @Autowired
    private ConsumerInstanceRepository consumerInstanceRepository;

    @BeforeEach
    void resetQueueState() {
        deadLetterRecordRepository.deleteAll();
        consumerInstanceRepository.deleteAll();
        messageRecordRepository.deleteAll();
        queueRepository.deleteAll();
    }

    @Test
    void statsAggregateMessagesDeadLettersAndConsumers() throws Exception {
        UUID queueId = createQueue("stats-full");
        QueueConfiguration queue = queueRepository.findById(queueId).orElseThrow();
        Instant now = Instant.now();

        // 13 messages across states; only one acknowledgement inside the window
        saveMessage(queue, MessageState.PUBLISHED, now.minusSeconds(5), null);
        saveMessage(queue, MessageState.PUBLISHED, now, null);
        saveMessage(queue, MessageState.QUEUED, now, null);
        saveMessage(queue, MessageState.QUEUED, now, null);
        saveMessage(queue, MessageState.QUEUED, now, null);
        saveMessage(queue, MessageState.PROCESSING, now, null);
        saveMessage(queue, MessageState.FAILED, now, null);
        saveMessage(queue, MessageState.ACKNOWLEDGED, now, now.minusSeconds(10));
        saveMessage(queue, MessageState.ACKNOWLEDGED, now, now.minusSeconds(7200));
        saveMessage(queue, MessageState.ACKNOWLEDGED, now, now.minusSeconds(7200));
        saveMessage(queue, MessageState.ACKNOWLEDGED, now, now.minusSeconds(7200));
        saveMessage(queue, MessageState.DEAD_LETTERED, now, null);
        saveMessage(queue, MessageState.EXPIRED, now, null);

        // 3 dead-letter records: 2 parked, 1 replayed
        deadLetterRecordRepository.save(new DeadLetterRecord(
                queue, UUID.randomUUID().toString(), "{}", "boom", 5, now, null));
        deadLetterRecordRepository.save(new DeadLetterRecord(
                queue, UUID.randomUUID().toString(), "{}", "boom", 5, now, null));
        DeadLetterRecord replayed = new DeadLetterRecord(
                queue, UUID.randomUUID().toString(), "{}", "boom", 5, now, null);
        replayed.markReplayed(now);
        deadLetterRecordRepository.save(replayed);

        // 3 consumers: 2 running, 1 stopped
        ConsumerInstance running1 = new ConsumerInstance(queue, "consumer-a", 2, 10, 0);
        running1.markRunning(now);
        consumerInstanceRepository.save(running1);
        ConsumerInstance running2 = new ConsumerInstance(queue, "consumer-b", 1, 10, 0);
        running2.markRunning(now);
        consumerInstanceRepository.save(running2);
        consumerInstanceRepository.save(new ConsumerInstance(queue, "consumer-c", 1, 10, 0));

        mockMvc.perform(get("/api/queues/{id}/stats", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("stats-full"))
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.totalMessages").value(13))
                .andExpect(jsonPath("$.messagesByState.PUBLISHED").value(2))
                .andExpect(jsonPath("$.messagesByState.QUEUED").value(3))
                .andExpect(jsonPath("$.messagesByState.PROCESSING").value(1))
                .andExpect(jsonPath("$.messagesByState.FAILED").value(1))
                .andExpect(jsonPath("$.messagesByState.ACKNOWLEDGED").value(4))
                .andExpect(jsonPath("$.messagesByState.DEAD_LETTERED").value(1))
                .andExpect(jsonPath("$.messagesByState.EXPIRED").value(1))
                .andExpect(jsonPath("$.messagesByState.RETRY_PENDING").value(0))
                // backlog = everything not acknowledged/dead-lettered/expired
                .andExpect(jsonPath("$.backlogDepth").value(7))
                .andExpect(jsonPath("$.deadLetterParked").value(2))
                .andExpect(jsonPath("$.consumersTotal").value(3))
                .andExpect(jsonPath("$.consumersRunning").value(2))
                .andExpect(jsonPath("$.ackedLastMinute").value(1))
                .andExpect(jsonPath("$.oldestPendingAgeMs").value(
                        org.hamcrest.Matchers.greaterThanOrEqualTo(5000)));
    }

    @Test
    void emptyQueueReportsAllZerosAndNullAge() throws Exception {
        UUID queueId = createQueue("stats-empty");

        MvcResult result = mockMvc.perform(get("/api/queues/{id}/stats", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalMessages").value(0))
                .andExpect(jsonPath("$.messagesByState.QUEUED").value(0))
                .andExpect(jsonPath("$.backlogDepth").value(0))
                .andExpect(jsonPath("$.deadLetterParked").value(0))
                .andExpect(jsonPath("$.consumersTotal").value(0))
                .andExpect(jsonPath("$.consumersRunning").value(0))
                .andExpect(jsonPath("$.ackedLastMinute").value(0))
                .andReturn();

        // JsonPath cannot distinguish "null" from "missing", so assert directly.
        // The global NON_NULL policy omits the field entirely when there is no
        // pending message; either "absent" or explicit null is acceptable.
        JsonNode age = objectMapper.readTree(result.getResponse().getContentAsString())
                .get("oldestPendingAgeMs");
        org.assertj.core.api.Assertions.assertThat(age == null || age.isNull())
                .as("oldestPendingAgeMs must be null/absent for an empty queue")
                .isTrue();
    }

    @Test
    void statsReturn404ForUnknownQueue() throws Exception {
        mockMvc.perform(get("/api/queues/{id}/stats", UUID.randomUUID()))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.code").value("NOT_FOUND"));
    }

    private void saveMessage(QueueConfiguration queue, MessageState state,
                             Instant publishedAt, Instant acknowledgedAt) {
        MessageRecord message = new MessageRecord(
                queue, UUID.randomUUID().toString(), "idem-" + UUID.randomUUID(), "{}", publishedAt);
        message.setState(state);
        if (acknowledgedAt != null) {
            message.setAcknowledgedAt(acknowledgedAt);
        }
        messageRecordRepository.save(message);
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
