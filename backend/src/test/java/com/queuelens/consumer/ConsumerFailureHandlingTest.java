package com.queuelens.consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.queuelens.AbstractIntegrationTest;
import com.queuelens.deadletter.DeadLetterRecord;
import com.queuelens.deadletter.DeadLetterRecordRepository;
import com.queuelens.deadletter.DeadLetterState;
import com.queuelens.message.MessageRecord;
import com.queuelens.message.MessageRecordRepository;
import com.queuelens.message.MessageState;
import com.queuelens.message.ProcessingAttempt;
import com.queuelens.message.ProcessingAttemptRepository;
import com.queuelens.queue.QueueConfiguration;
import com.queuelens.queue.QueueConfigurationRepository;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.awaitility.Awaitility;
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
 * Failure handling: an interrupted delivery is detected on redelivery and
 * its dangling attempt is closed as {@code INTERRUPTED}, an unexpected
 * processor crash dead-letters the message with its cause, residue the
 * database could not record is reconciled when the consumer starts, and the
 * whole path ends with broker and database agreeing.
 *
 * <p>Synchronisation uses Awaitility conditions on real state — never
 * fixed sleeps.</p>
 */
@AutoConfigureMockMvc
class ConsumerFailureHandlingTest extends AbstractIntegrationTest {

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
    private DeadLetterRecordRepository deadLetterRecordRepository;

    @Autowired
    private ConsumerRuntime consumerRuntime;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @BeforeEach
    void isolateQueues() {
        consumerRuntime.stopAll();
        deadLetterRecordRepository.deleteAll();
        messageRecordRepository.deleteAll();
        queueRepository.deleteAll();
    }

    @Test
    void redeliveredDeliveryCompletesTheInterruptedAttemptAndProcessesAgain() throws Exception {
        UUID queueId = createQueue("cf-redeliver", null);
        publish(queueId, "r1", "{\"n\":1}");
        MessageRecord record = messageRecordRepository
                .findByQueueIdAndIdempotencyKey(queueId, "r1").orElseThrow();
        // State a crashed consumer leaves behind: the row is mid-flight with
        // an open attempt while the broker still holds the delivery.
        simulateInterruptedAttempt(record);

        // Requeue through the broker so the next delivery carries the
        // redelivered flag, exactly as it would after a consumer crash.
        rabbitTemplate.execute(channel -> {
            com.rabbitmq.client.GetResponse delivery =
                    channel.basicGet("ql.cf-redeliver", false);
            assertThat(delivery).as("published message must be ready in the work queue")
                    .isNotNull();
            channel.basicNack(delivery.getEnvelope().getDeliveryTag(), false, true);
            return null;
        });

        startConsumer(queueId);
        awaitState(queueId, MessageState.ACKNOWLEDGED, 1);

        assertInterruptedThenSucceeded(record, 2);
        assertThat(readyMessages("ql.cf-redeliver")).isZero();
    }

    /**
     * The broker does not always flag a redelivery (a replayed message, for
     * example). The begin transaction's safety net must still close the
     * dangling attempt so two attempts can never be in flight for one row.
     */
    @Test
    void deliveryToAnInFlightRowWithoutTheRedeliveredFlagStillClosesTheOrphan()
            throws Exception {
        UUID queueId = createQueue("cf-orphan", null);
        publish(queueId, "o1", "{\"n\":2}");
        MessageRecord record = messageRecordRepository
                .findByQueueIdAndIdempotencyKey(queueId, "o1").orElseThrow();
        simulateInterruptedAttempt(record);

        // No requeue: the delivery arrives with redelivered=false.
        startConsumer(queueId);
        awaitState(queueId, MessageState.ACKNOWLEDGED, 1);

        assertInterruptedThenSucceeded(record, 2);
    }

    @Test
    void unexpectedProcessorCrashDeadLettersTheMessageWithItsCause() throws Exception {
        UUID queueId = createQueue("cf-crash", null);
        publish(queueId, "x1", "{\"__ql_crash\":true}");

        startConsumer(queueId);
        awaitState(queueId, MessageState.DEAD_LETTERED, 1);
        // rejected without requeue: the DLX routed the copy to the DLQ
        awaitReadyMessages("ql.dlq.cf-crash", 1);
        assertThat(readyMessages("ql.cf-crash")).isZero();

        MessageRecord record = messageRecordRepository
                .findByQueueIdAndIdempotencyKey(queueId, "x1").orElseThrow();
        assertThat(record.getState()).isEqualTo(MessageState.DEAD_LETTERED);
        assertThat(record.getLastError()).contains("__ql_crash");
        assertThat(record.getAttemptCount()).isEqualTo(1);

        List<ProcessingAttempt> attempts =
                attemptRepository.findAttemptsForMessage(record.getId());
        assertThat(attempts).singleElement().satisfies(attempt -> {
            assertThat(attempt.getOutcome())
                    .isEqualTo(ProcessingAttempt.AttemptOutcome.FAILURE);
            assertThat(attempt.getErrorDetail()).contains("__ql_crash");
            assertThat(attempt.getFinishedAt()).isNotNull();
        });

        DeadLetterRecord parked = deadLetterRecordRepository
                .findByBrokerMessageId(record.getBrokerMessageId()).orElseThrow();
        assertThat(parked.getState()).isEqualTo(DeadLetterState.PARKED);
        assertThat(parked.getPayload()).contains("__ql_crash");
        assertThat(parked.getFailureReason()).contains("__ql_crash");
        assertThat(parked.getSourceMessageId()).isEqualTo(record.getId());
        assertThat(parked.getRetryCount()).isZero();
        assertThat(parked.getFailedAt()).isNotNull();

        mockMvc.perform(get("/api/queues/{id}/stats", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.deadLetterParked").value(1))
                .andExpect(jsonPath("$.messagesByState.DEAD_LETTERED").value(1))
                .andExpect(jsonPath("$.backlogDepth").value(0));
    }

    /**
     * A recording that failed at reject time (the database was down) leaves
     * the copy in the DLQ with no record. The sweep on the next consumer
     * start must reconcile it instead of letting the two diverge.
     */
    @Test
    void deadLetterResidueIsReconciledWhenTheConsumerStarts() throws Exception {
        UUID queueId = createQueue("cf-sweep", null);
        QueueConfiguration queue = queueRepository.findById(queueId).orElseThrow();
        MessageRecord record = messageRecordRepository.saveAndFlush(new MessageRecord(
                queue, UUID.randomUUID().toString(), "sweep-1", "{\"poison\":true}",
                Instant.now()));
        simulateInterruptedAttempt(record);
        // The delivery already dead-lettered by the broker while nothing
        // could record it (simulated by publishing straight to the DLQ).
        publishRaw("ql.dlq.cf-sweep", record.getBrokerMessageId(), "{\"poison\":true}");
        assertThat(readyMessages("ql.dlq.cf-sweep")).isEqualTo(1);

        startConsumer(queueId);

        Awaitility.await("dead-letter residue recorded")
                .atMost(TIMEOUT)
                .until(() -> deadLetterRecordRepository
                        .findByBrokerMessageId(record.getBrokerMessageId()).isPresent());

        DeadLetterRecord parked = deadLetterRecordRepository
                .findByBrokerMessageId(record.getBrokerMessageId()).orElseThrow();
        assertThat(parked.getState()).isEqualTo(DeadLetterState.PARKED);
        assertThat(parked.getSourceMessageId()).isEqualTo(record.getId());
        assertThat(parked.getPayload()).isEqualTo("{\"poison\":true}");
        assertThat(parked.getFailureReason()).contains("reconciliation");

        MessageRecord reloaded = messageRecordRepository.findById(record.getId()).orElseThrow();
        assertThat(reloaded.getState()).isEqualTo(MessageState.DEAD_LETTERED);

        List<ProcessingAttempt> attempts =
                attemptRepository.findAttemptsForMessage(record.getId());
        assertThat(attempts).singleElement().satisfies(attempt -> {
            assertThat(attempt.getOutcome())
                    .isEqualTo(ProcessingAttempt.AttemptOutcome.INTERRUPTED);
            assertThat(attempt.getErrorDetail()).contains("reconciliation");
            assertThat(attempt.getFinishedAt()).isNotNull();
            assertThat(attempt.getDurationMs()).isNotNull();
        });

        // the sweep consumed the broker copy: database and broker agree again
        awaitReadyMessages("ql.dlq.cf-sweep", 0);
    }

    // --- helpers ----------------------------------------------------------

    /** Leaves the row exactly as a consumer crash mid-flight leaves it. */
    private void simulateInterruptedAttempt(MessageRecord record) {
        record.setState(MessageState.PROCESSING);
        record.setAttemptCount(1);
        record.setProcessingStartedAt(Instant.now());
        messageRecordRepository.saveAndFlush(record);
        attemptRepository.saveAndFlush(new ProcessingAttempt(record, null, 1, Instant.now()));
    }

    /** Asserts the interrupted attempt was closed and a fresh one succeeded. */
    private void assertInterruptedThenSucceeded(MessageRecord record, int expectedAttempts) {
        MessageRecord reloaded = messageRecordRepository.findById(record.getId()).orElseThrow();
        assertThat(reloaded.getState()).isEqualTo(MessageState.ACKNOWLEDGED);
        assertThat(reloaded.getAttemptCount()).isEqualTo(expectedAttempts);

        List<ProcessingAttempt> attempts =
                attemptRepository.findAttemptsForMessage(record.getId());
        assertThat(attempts).hasSize(expectedAttempts);
        assertThat(attempts.getFirst().getOutcome())
                .isEqualTo(ProcessingAttempt.AttemptOutcome.INTERRUPTED);
        assertThat(attempts.getFirst().getErrorDetail()).contains("interrupted");
        assertThat(attempts.getFirst().getFinishedAt()).isNotNull();
        assertThat(attempts.getFirst().getDurationMs()).isNotNull();
        assertThat(attempts.getLast().getOutcome())
                .isEqualTo(ProcessingAttempt.AttemptOutcome.SUCCESS);
        assertThat(attempts.getLast().getErrorDetail()).isNull();
    }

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

    private void publish(UUID queueId, String key, String payload) throws Exception {
        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"" + key + "\",\"payload\":\""
                                + payload.replace("\"", "\\\"") + "\"}"))
                .andExpect(status().isCreated());
    }

    /** Publishes straight to a broker queue with a chosen message id. */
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
