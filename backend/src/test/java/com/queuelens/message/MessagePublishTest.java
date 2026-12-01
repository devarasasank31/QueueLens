package com.queuelens.message;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.queuelens.AbstractIntegrationTest;
import com.queuelens.broker.BrokerTopology;
import com.queuelens.history.AuditEvent;
import com.queuelens.history.AuditEventRepository;
import com.queuelens.queue.QueueConfiguration;
import com.queuelens.queue.QueueConfigurationRepository;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

/**
 * Publishing API: idempotency, capacity guards, queue-state guards, batch
 * atomicity, and a latch-synchronized concurrent duplicate-key race.
 */
@AutoConfigureMockMvc
class MessagePublishTest extends AbstractIntegrationTest {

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

    @Autowired
    private MessageService messageService;

    @Autowired
    private BrokerTopology brokerTopology;

    @BeforeEach
    void resetQueueState() {
        messageRecordRepository.deleteAll();
        queueRepository.deleteAll();
    }

    @Test
    void publishStoresMessageWith201AndAudits() throws Exception {
        UUID queueId = createQueue("pub-basic", null);

        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .header("X-Actor", "dana")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"order-1\",\"payload\":\"{\\\"total\\\":42}\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.id").isNotEmpty())
                .andExpect(jsonPath("$.queueId").value(queueId.toString()))
                .andExpect(jsonPath("$.idempotencyKey").value("order-1"))
                .andExpect(jsonPath("$.state").value("QUEUED"))
                .andExpect(jsonPath("$.attemptCount").value(0))
                .andExpect(jsonPath("$.brokerMessageId").isNotEmpty())
                .andExpect(jsonPath("$.publishedAt").isNotEmpty());

        org.assertj.core.api.Assertions.assertThat(messageRecordRepository.countByQueueId(queueId))
                .isEqualTo(1);
        org.assertj.core.api.Assertions.assertThat(auditEvents(queueId))
                .extracting(AuditEvent::getAction)
                .containsExactlyInAnyOrder(AuditEvent.AuditAction.QUEUE_CREATED,
                        AuditEvent.AuditAction.MESSAGE_PUBLISHED);
        org.assertj.core.api.Assertions.assertThat(auditEvents(queueId))
                .filteredOn(e -> e.getAction() == AuditEvent.AuditAction.MESSAGE_PUBLISHED)
                .first()
                .extracting(AuditEvent::getActor)
                .isEqualTo("dana");
    }

    @Test
    void duplicateIdempotencyKeyReplaysOriginalWithoutSecondRowOrAudit() throws Exception {
        UUID queueId = createQueue("pub-idem", null);
        String first = "{\"idempotencyKey\":\"same-key\",\"payload\":\"original\"}";

        MvcResult created = mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(first))
                .andExpect(status().isCreated())
                .andReturn();
        String createdId = read(created).get("id").asText();

        // same key, different payload: original wins, 200 instead of 201
        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"same-key\",\"payload\":\"changed\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(createdId))
                .andExpect(jsonPath("$.payload").value("original"));

        org.assertj.core.api.Assertions.assertThat(messageRecordRepository.countByQueueId(queueId))
                .isEqualTo(1);
        org.assertj.core.api.Assertions.assertThat(auditEvents(queueId))
                .filteredOn(e -> e.getAction() == AuditEvent.AuditAction.MESSAGE_PUBLISHED)
                .hasSize(1);
    }

    @Test
    void publishIsRefusedWhileQueueIsPaused() throws Exception {
        UUID queueId = createQueue("pub-paused", null);
        mockMvc.perform(post("/api/queues/{id}/pause", queueId))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"k\",\"payload\":\"{}\"}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("CONFLICT"))
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.containsString("Cannot publish")));

        org.assertj.core.api.Assertions.assertThat(messageRecordRepository.countByQueueId(queueId))
                .isZero();
    }

    @Test
    void publishToUnknownQueueReturns404() throws Exception {
        mockMvc.perform(post("/api/queues/{id}/messages", UUID.randomUUID())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"k\",\"payload\":\"{}\"}"))
                .andExpect(status().isNotFound());
    }

    @Test
    void capacityGuardRejectsOverflowButFreesAfterAcknowledgement() throws Exception {
        UUID queueId = createQueue("pub-capacity", "{\"maxCapacity\":2}");

        publish(queueId, "c1");
        publish(queueId, "c2");

        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"c3\",\"payload\":\"{}\"}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.containsString("at capacity")));

        org.assertj.core.api.Assertions.assertThat(messageRecordRepository.countByQueueId(queueId))
                .isEqualTo(2);

        // acknowledging a message frees capacity: only pending messages count
        MessageRecord first = messageRecordRepository
                .findByQueueId(queueId, PageRequest.of(0, 1)).getContent().getFirst();
        first.setState(MessageState.ACKNOWLEDGED);
        first.setAcknowledgedAt(Instant.now());
        messageRecordRepository.saveAndFlush(first);

        publish(queueId, "c3");
        org.assertj.core.api.Assertions.assertThat(messageRecordRepository.countByQueueId(queueId))
                .isEqualTo(3);
    }

    /**
     * Two operators publish the same idempotency key at the same instant
     * (released together by a latch). Whichever insert loses the unique-index
     * race must come back as a replay: exactly one row and one publish audit
     * entry may exist afterwards.
     */
    @Test
    void concurrentPublishWithSameKeyStoresExactlyOneMessage() throws Exception {
        QueueConfiguration queue = new QueueConfiguration("pub-race", null);
        queueRepository.saveAndFlush(queue);
        // The row was inserted directly, so declare the topology the queue
        // API would have: an unroutable publish now fails instead of being
        // silently discarded by the broker.
        brokerTopology.declare("pub-race");
        UUID queueId = queue.getId();

        int threads = 2;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            java.util.concurrent.Callable<Boolean> attempt = () -> {
                ready.countDown();
                if (!start.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("start latch never released");
                }
                return messageService.publish(
                        queueId, new MessagePublishRequest("race-key", "{}"), "racer").created();
            };
            List<Future<Boolean>> futures = List.of(pool.submit(attempt), pool.submit(attempt));

            org.assertj.core.api.Assertions.assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            List<Boolean> createdFlags = futures.stream().map(f -> {
                try {
                    return f.get(10, TimeUnit.SECONDS);
                } catch (Exception ex) {
                    throw new AssertionError("publish attempt failed", ex);
                }
            }).toList();

            org.assertj.core.api.Assertions.assertThat(createdFlags)
                    .containsExactlyInAnyOrder(true, false);
            org.assertj.core.api.Assertions.assertThat(messageRecordRepository.countByQueueId(queueId))
                    .isEqualTo(1);
            org.assertj.core.api.Assertions.assertThat(auditEvents(queueId))
                    .extracting(AuditEvent::getAction)
                    .containsExactly(AuditEvent.AuditAction.MESSAGE_PUBLISHED);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void batchPublishCreatesNewAndReplaysExistingKeys() throws Exception {
        UUID queueId = createQueue("pub-batch", null);
        String existingId = publish(queueId, "b1");
        publish(queueId, "b2");

        String batch = "{\"messages\":["
                + "{\"idempotencyKey\":\"b1\",\"payload\":\"x\"},"
                + "{\"idempotencyKey\":\"b3\",\"payload\":\"x\"},"
                + "{\"idempotencyKey\":\"b4\",\"payload\":\"x\"}]}";

        mockMvc.perform(post("/api/queues/{id}/messages/batch", queueId)
                        .header("X-Actor", "erin")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(batch))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.created").value(2))
                .andExpect(jsonPath("$.existing").value(1))
                .andExpect(jsonPath("$.messageIds.length()").value(3))
                .andExpect(jsonPath("$.messageIds[0]").value(existingId));

        org.assertj.core.api.Assertions.assertThat(messageRecordRepository.countByQueueId(queueId))
                .isEqualTo(4);
        org.assertj.core.api.Assertions.assertThat(auditEvents(queueId))
                .extracting(AuditEvent::getAction)
                .contains(AuditEvent.AuditAction.MESSAGES_BATCH_PUBLISHED);

        // repeating the same batch creates nothing and answers 200
        mockMvc.perform(post("/api/queues/{id}/messages/batch", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(batch))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.created").value(0))
                .andExpect(jsonPath("$.existing").value(3));
    }

    @Test
    void batchPublishIsAtomicWhenCapacityIsExceeded() throws Exception {
        UUID queueId = createQueue("pub-batch-cap", "{\"maxCapacity\":3}");
        publish(queueId, "keep-1");

        String tooBig = "{\"messages\":["
                + "{\"idempotencyKey\":\"n1\",\"payload\":\"x\"},"
                + "{\"idempotencyKey\":\"n2\",\"payload\":\"x\"},"
                + "{\"idempotencyKey\":\"n3\",\"payload\":\"x\"}]}";

        mockMvc.perform(post("/api/queues/{id}/messages/batch", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(tooBig))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.containsString("at capacity")));

        // none of the batch was stored
        org.assertj.core.api.Assertions.assertThat(messageRecordRepository.countByQueueId(queueId))
                .isEqualTo(1);
        org.assertj.core.api.Assertions.assertThat(auditEvents(queueId))
                .extracting(AuditEvent::getAction)
                .doesNotContain(AuditEvent.AuditAction.MESSAGES_BATCH_PUBLISHED);
    }

    @Test
    void batchRejectsEmptyListWith400() throws Exception {
        UUID queueId = createQueue("pub-batch-empty", null);

        mockMvc.perform(post("/api/queues/{id}/messages/batch", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"messages\":[]}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_FAILED"));
    }

    private List<AuditEvent> auditEvents(UUID queueId) {
        return auditEventRepository.findByTargetTypeAndTargetIdOrderByOccurredAtDesc(
                "QUEUE", queueId);
    }

    private JsonNode read(MvcResult result) throws Exception {
        return objectMapper.readTree(result.getResponse().getContentAsString());
    }

    private String publish(UUID queueId, String key) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"" + key + "\",\"payload\":\"{}\"}"))
                .andExpect(status().isCreated())
                .andReturn();
        return read(result).get("id").asText();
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
        return UUID.fromString(read(result).get("id").asText());
    }
}
