package com.queuelens.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.queuelens.AbstractIntegrationTest;
import com.queuelens.exception.ConflictException;
import com.queuelens.message.MessageRecord;
import com.queuelens.message.MessageRecordRepository;
import com.queuelens.message.MessageState;
import com.queuelens.message.ProcessingAttempt;
import com.queuelens.message.ProcessingAttemptRepository;
import com.queuelens.queue.QueueConfiguration;
import com.queuelens.queue.QueueConfigurationRepository;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.data.domain.PageRequest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

/**
 * Consumer runtime: manual-ack deliveries move rows
 * {@code QUEUED → PROCESSING → ACKNOWLEDGED|FAILED} with a
 * {@link ProcessingAttempt} per delivery, duplicate/foreign deliveries are
 * settled without corrupting state, and start/stop gate on queue status.
 *
 * <p>Synchronisation uses Awaitility conditions on real state — never
 * fixed sleeps.</p>
 */
@AutoConfigureMockMvc
class ConsumerProcessingTest extends AbstractIntegrationTest {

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
    private ProcessingAttemptRepository attemptRepository;

    @Autowired
    private ConsumerInstanceRepository consumerInstanceRepository;

    @Autowired
    private ConsumerRuntime consumerRuntime;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @BeforeEach
    void isolateQueues() {
        consumerRuntime.stopAll();
        messageRecordRepository.deleteAll();
        queueRepository.deleteAll();
    }

    @AfterEach
    void stopConsumers() {
        consumerRuntime.stopAll();
    }

    @Test
    void consumingAcknowledgesMessagesAndRecordsSuccessfulAttempts() throws Exception {
        UUID queueId = createQueue("ct-happy", null);
        publish(queueId, "h1", "{\"n\":1}");
        publish(queueId, "h2", "{\"n\":2}");
        publish(queueId, "h3", "{\"n\":3}");

        startConsumer(queueId);
        awaitState(queueId, MessageState.ACKNOWLEDGED, 3);

        // every delivery was acked: the broker holds nothing back
        assertThat(readyMessages("ql.ct-happy")).isZero();

        List<MessageRecord> messages = messagesOf(queueId);
        assertThat(messages).hasSize(3);
        for (MessageRecord message : messages) {
            assertThat(message.getState()).isEqualTo(MessageState.ACKNOWLEDGED);
            assertThat(message.getAttemptCount()).isEqualTo(1);
            assertThat(message.getAcknowledgedAt()).isNotNull();
            assertThat(message.getProcessingStartedAt()).isNotNull();
            assertThat(message.getLastProcessingMs()).isNotNull();
            assertThat(message.getConsumerId()).isNotNull();
            assertThat(message.getLastError()).isNull();

            List<ProcessingAttempt> attempts =
                    attemptRepository.findAttemptsForMessage(message.getId());
            assertThat(attempts).singleElement().satisfies(attempt -> {
                assertThat(attempt.getAttemptNo()).isEqualTo(1);
                assertThat(attempt.getOutcome())
                        .isEqualTo(ProcessingAttempt.AttemptOutcome.SUCCESS);
                assertThat(attempt.getStartedAt()).isNotNull();
                assertThat(attempt.getFinishedAt()).isNotNull();
                assertThat(attempt.getDurationMs()).isNotNull();
                assertThat(attempt.getErrorDetail()).isNull();
            });
        }

        QueueConfiguration queue = queueRepository.findById(queueId).orElseThrow();
        ConsumerInstance instance =
                consumerInstanceRepository.findByQueueIdAndName(queueId, "default").orElseThrow();
        assertThat(instance.getState()).isEqualTo(ConsumerState.RUNNING);
        assertThat(instance.getStartedAt()).isNotNull();
        assertThat(instance.getStoppedAt()).isNull();
        assertThat(instance.getConcurrency()).isEqualTo(queue.getConsumerConcurrency());
        assertThat(instance.getPrefetchCount()).isEqualTo(queue.getPrefetchCount());

        mockMvc.perform(get("/api/queues/{id}/stats", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalMessages").value(3))
                .andExpect(jsonPath("$.messagesByState.ACKNOWLEDGED").value(3))
                .andExpect(jsonPath("$.backlogDepth").value(0))
                .andExpect(jsonPath("$.consumersRunning").value(1));
    }

    @Test
    void failedProcessingMarksMessageFailedAndAcknowledgesExactlyOnce() throws Exception {
        UUID queueId = createQueue("ct-fail", null);
        publish(queueId, "f1", "{\"__ql_fail\":true}");

        startConsumer(queueId);
        awaitState(queueId, MessageState.FAILED, 1);

        MessageRecord message = messagesOf(queueId).getFirst();
        assertThat(message.getState()).isEqualTo(MessageState.FAILED);
        assertThat(message.getAttemptCount()).isEqualTo(1);
        assertThat(message.getAcknowledgedAt()).isNull();
        assertThat(message.getLastError()).contains("__ql_fail");
        assertThat(message.getLastProcessingMs()).isNotNull();

        List<ProcessingAttempt> attempts =
                attemptRepository.findAttemptsForMessage(message.getId());
        assertThat(attempts).singleElement().satisfies(attempt -> {
            assertThat(attempt.getOutcome()).isEqualTo(ProcessingAttempt.AttemptOutcome.FAILURE);
            assertThat(attempt.getErrorDetail()).contains("__ql_fail");
            assertThat(attempt.getFinishedAt()).isNotNull();
        });

        // the failure was settled with an ack: no redelivery loop, no DLQ entry
        assertThat(readyMessages("ql.ct-fail")).isZero();
        assertThat(readyMessages("ql.dlq.ct-fail")).isZero();
    }

    @Test
    void duplicateDeliveryOfAcknowledgedMessageIsAcknowledgedWithoutReprocessing()
            throws Exception {
        UUID queueId = createQueue("ct-dup", null);
        publish(queueId, "d1", "{}");
        startConsumer(queueId);
        awaitState(queueId, MessageState.ACKNOWLEDGED, 1);
        consumerRuntime.stop(queueId);

        MessageRecord record = messagesOf(queueId).getFirst();

        // Hand the exact same broker message (same message_id) back to the queue.
        publishRaw("ql.ct-dup", record.getBrokerMessageId(), "{}");
        assertThat(readyMessages("ql.ct-dup")).isEqualTo(1);

        startConsumer(queueId);
        awaitReadyMessages("ql.ct-dup", 0);

        MessageRecord reloaded = messageRecordRepository.findById(record.getId()).orElseThrow();
        assertThat(reloaded.getState()).isEqualTo(MessageState.ACKNOWLEDGED);
        assertThat(reloaded.getAttemptCount()).isEqualTo(1);
        assertThat(attemptRepository.findAttemptsForMessage(record.getId()))
                .singleElement()
                .extracting(ProcessingAttempt::getOutcome)
                .isEqualTo(ProcessingAttempt.AttemptOutcome.SUCCESS);
        // acked, not rejected: nothing may end up in the dead-letter queue
        assertThat(readyMessages("ql.dlq.ct-dup")).isZero();
    }

    @Test
    void deliveryWithUnknownMessageIdIsAcknowledgedAndDroppedWithoutRows() throws Exception {
        UUID queueId = createQueue("ct-unknown", null);
        startConsumer(queueId);

        publishRaw("ql.ct-unknown", UUID.randomUUID().toString(), "{\"orphan\":true}");
        awaitReadyMessages("ql.ct-unknown", 0);

        assertThat(messageRecordRepository.countByQueueId(queueId)).isZero();
        assertThat(attemptRepository.count()).isZero();
        assertThat(readyMessages("ql.dlq.ct-unknown")).isZero();
    }

    @Test
    void deliveryWithoutMessageIdIsRejectedToTheDeadLetterQueue() throws Exception {
        UUID queueId = createQueue("ct-nomsgid", null);
        startConsumer(queueId);

        publishRaw("ql.ct-nomsgid", null, "{\"poison\":true}");

        // rejected without requeue -> the queue's DLX routes it to the DLQ
        awaitReadyMessages("ql.ct-nomsgid", 0);
        awaitReadyMessages("ql.dlq.ct-nomsgid", 1);
        assertThat(messageRecordRepository.countByQueueId(queueId)).isZero();
        assertThat(attemptRepository.count()).isZero();
    }

    @Test
    void consumerRefusesToStartForPausedQueue() throws Exception {
        UUID queueId = createQueue("ct-paused", null);
        mockMvc.perform(post("/api/queues/{id}/pause", queueId))
                .andExpect(status().isOk());

        QueueConfiguration paused = queueRepository.findById(queueId).orElseThrow();
        assertThatThrownBy(() -> consumerRuntime.start(paused))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("Cannot start consumer");
        assertThat(consumerRuntime.isRunning(queueId)).isFalse();
    }

    @Test
    void concurrentConsumersProcessEveryMessageExactlyOnce() throws Exception {
        UUID queueId = createQueue("ct-parallel",
                "{\"consumerConcurrency\":4,\"prefetchCount\":5}");
        for (int i = 1; i <= 10; i++) {
            publish(queueId, "p" + i, "{\"i\":" + i + "}");
        }

        startConsumer(queueId);
        awaitState(queueId, MessageState.ACKNOWLEDGED, 10);

        assertThat(messageRecordRepository.countByQueueId(queueId)).isEqualTo(10);
        assertThat(attemptRepository.count()).isEqualTo(10);
        assertThat(attemptRepository.findAll())
                .allSatisfy(attempt -> assertThat(attempt.getOutcome())
                        .isEqualTo(ProcessingAttempt.AttemptOutcome.SUCCESS));
        assertThat(readyMessages("ql.ct-parallel")).isZero();

        ConsumerInstance instance =
                consumerInstanceRepository.findByQueueIdAndName(queueId, "default").orElseThrow();
        assertThat(instance.getConcurrency()).isEqualTo(4);
        assertThat(instance.getPrefetchCount()).isEqualTo(5);
    }

    @Test
    void stoppingConsumerHaltsProcessingAndMarksInstanceStopped() throws Exception {
        UUID queueId = createQueue("ct-stop", null);
        publish(queueId, "s1", "{}");
        startConsumer(queueId);
        awaitState(queueId, MessageState.ACKNOWLEDGED, 1);

        consumerRuntime.stop(queueId);
        assertThat(consumerRuntime.isRunning(queueId)).isFalse();
        ConsumerInstance instance =
                consumerInstanceRepository.findByQueueIdAndName(queueId, "default").orElseThrow();
        assertThat(instance.getState()).isEqualTo(ConsumerState.STOPPED);
        assertThat(instance.getStoppedAt()).isNotNull();

        // with no consumer attached a new publish simply waits in the queue
        publish(queueId, "s2", "{}");
        MessageRecord waiting = messageRecordRepository
                .findByQueueIdAndIdempotencyKey(queueId, "s2").orElseThrow();
        assertThat(waiting.getState()).isEqualTo(MessageState.QUEUED);
        assertThat(readyMessages("ql.ct-stop")).isEqualTo(1);
    }

    @Test
    void processingDelayIsHonoredAndMeasured() throws Exception {
        UUID queueId = createQueue("ct-delay", "{\"processingDelayMs\":60}");
        publish(queueId, "slow", "{}");

        startConsumer(queueId);
        awaitState(queueId, MessageState.ACKNOWLEDGED, 1);

        MessageRecord message = messagesOf(queueId).getFirst();
        // 60 ms of configured work, measured wall-clock (small margin for
        // clock granularity on Windows)
        assertThat(message.getLastProcessingMs()).isGreaterThanOrEqualTo(40);
        assertThat(message.getProcessingStartedAt()).isNotNull();
        assertThat(message.getAcknowledgedAt())
                .isAfterOrEqualTo(message.getProcessingStartedAt());

        ProcessingAttempt attempt =
                attemptRepository.findAttemptsForMessage(message.getId()).getFirst();
        assertThat(attempt.getDurationMs()).isGreaterThanOrEqualTo(40);
    }

    // --- helpers ----------------------------------------------------------

    private void startConsumer(UUID queueId) {
        consumerRuntime.start(queueRepository.findById(queueId).orElseThrow());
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

    private void awaitReadyMessages(String brokerQueue, int expected) {
        Awaitility.await("ready messages in " + brokerQueue)
                .atMost(TIMEOUT)
                .until(() -> readyMessages(brokerQueue) == expected);
    }

    private List<MessageRecord> messagesOf(UUID queueId) {
        return messageRecordRepository
                .findByQueueId(queueId, PageRequest.of(0, 50)).getContent();
    }

    private void publish(UUID queueId, String key, String payload) throws Exception {
        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"" + key + "\",\"payload\":\""
                                + payload.replace("\"", "\\\"") + "\"}"))
                .andExpect(status().isCreated());
    }

    /** Publishes straight to the work queue with a chosen message id. */
    private void publishRaw(String routingKey, String messageId, String payload) {
        Boolean confirmed = rabbitTemplate.execute(channel -> {
            channel.confirmSelect();
            com.rabbitmq.client.AMQP.BasicProperties properties =
                    new com.rabbitmq.client.AMQP.BasicProperties.Builder()
                            .messageId(messageId)
                            .contentType("application/json")
                            .build();
            channel.basicPublish("", routingKey, false, properties,
                    payload.getBytes(StandardCharsets.UTF_8));
            return channel.waitForConfirms(5_000);
        });
        assertThat(confirmed)
                .as("broker must confirm the raw publish to %s", routingKey)
                .isTrue();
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
        return UUID.fromString(
                objectMapper.readTree(result.getResponse().getContentAsString())
                        .get("id").asText());
    }
}
