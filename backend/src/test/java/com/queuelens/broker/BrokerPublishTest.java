package com.queuelens.broker;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.queuelens.AbstractIntegrationTest;
import com.queuelens.message.MessageRecord;
import com.queuelens.message.MessageRecordRepository;
import com.queuelens.message.MessageState;
import com.queuelens.queue.QueueConfiguration;
import com.queuelens.queue.QueueConfigurationRepository;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

/**
 * Publisher confirms and broker topology lifecycle: a publish only succeeds
 * after RabbitMQ has confirmed it (row moves to {@code QUEUED} and the
 * payload is visible in the work queue), replays never duplicate a
 * confirmed delivery while an unconfirmed row is re-sent, and queue
 * create/startup/delete/purge keep the broker in step with the database.
 */
@AutoConfigureMockMvc
class BrokerPublishTest extends AbstractIntegrationTest {

    private static final long RECEIVE_TIMEOUT_MS = 5_000;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @Autowired
    private QueueConfigurationRepository queueRepository;

    @Autowired
    private MessageRecordRepository messageRecordRepository;

    @Autowired
    private BrokerStartupSync brokerStartupSync;

    @BeforeEach
    void resetQueueState() {
        messageRecordRepository.deleteAll();
        queueRepository.deleteAll();
    }

    @Test
    void confirmedPublishMovesRowToQueuedAndDeliversToBroker() throws Exception {
        UUID queueId = createQueue("bp-confirm");

        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"bp-1\",\"payload\":\"{\\\"a\\\":1}\"}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.state").value("QUEUED"));

        Message delivered = rabbitTemplate.receive("ql.bp-confirm", RECEIVE_TIMEOUT_MS);
        org.assertj.core.api.Assertions.assertThat(delivered).isNotNull();
        org.assertj.core.api.Assertions.assertThat(
                        new String(delivered.getBody(), StandardCharsets.UTF_8))
                .isEqualTo("{\"a\":1}");
        org.assertj.core.api.Assertions.assertThat(
                        delivered.getMessageProperties().getHeaders().get("idempotency-key"))
                .isEqualTo("bp-1");

        // the confirm really landed: nothing is left waiting in the queue
        assertReadyMessages("ql.bp-confirm", 0);
    }

    @Test
    void replayOfConfirmedMessageDoesNotDuplicateBrokerDelivery() throws Exception {
        UUID queueId = createQueue("bp-replay");
        String body = "{\"idempotencyKey\":\"rp-1\",\"payload\":\"once\"}";

        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.state").value("QUEUED"));
        org.assertj.core.api.Assertions.assertThat(
                rabbitTemplate.receive("ql.bp-replay", RECEIVE_TIMEOUT_MS)).isNotNull();

        // same key again: replay answers 200 with the original row
        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("QUEUED"));

        // a confirmed delivery must not be sent a second time
        assertReadyMessages("ql.bp-replay", 0);
        org.assertj.core.api.Assertions.assertThat(messageRecordRepository.countByQueueId(queueId))
                .isEqualTo(1);
    }

    /**
     * A row stuck in {@code PUBLISHED} (the confirm was lost or the broker
     * was down during the original call) must be re-sent when the client
     * retries with the same idempotency key.
     */
    @Test
    void replayOfUnconfirmedMessageReSendsToBroker() throws Exception {
        UUID queueId = createQueue("bp-retry");
        String body = "{\"idempotencyKey\":\"rt-1\",\"payload\":\"recover\"}";

        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isCreated());
        org.assertj.core.api.Assertions.assertThat(
                rabbitTemplate.receive("ql.bp-retry", RECEIVE_TIMEOUT_MS)).isNotNull();

        // simulate a lost confirm: the row never reached QUEUED
        MessageRecord stuck = messageRecordRepository
                .findByQueueIdAndIdempotencyKey(queueId, "rt-1").orElseThrow();
        stuck.setState(MessageState.PUBLISHED);
        stuck.setQueuedAt(null);
        messageRecordRepository.saveAndFlush(stuck);

        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(body))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("QUEUED"));

        Message redelivered = rabbitTemplate.receive("ql.bp-retry", RECEIVE_TIMEOUT_MS);
        org.assertj.core.api.Assertions.assertThat(redelivered).isNotNull();
        org.assertj.core.api.Assertions.assertThat(
                        new String(redelivered.getBody(), StandardCharsets.UTF_8))
                .isEqualTo("recover");
    }

    @Test
    void batchPublishDeliversEveryNewMessageToBroker() throws Exception {
        UUID queueId = createQueue("bp-batch");

        String batch = "{\"messages\":["
                + "{\"idempotencyKey\":\"b1\",\"payload\":\"one\"},"
                + "{\"idempotencyKey\":\"b2\",\"payload\":\"two\"},"
                + "{\"idempotencyKey\":\"b3\",\"payload\":\"three\"}]}";

        mockMvc.perform(post("/api/queues/{id}/messages/batch", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(batch))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.created").value(3))
                .andExpect(jsonPath("$.existing").value(0));

        assertReadyMessages("ql.bp-batch", 3);
    }

    @Test
    void queueCreationDeclaresWorkQueueDlqAndDeadLetterExchange() throws Exception {
        createQueue("bp-topology");

        org.assertj.core.api.Assertions.assertThat(amqpAdmin.getQueueInfo("ql.bp-topology"))
                .isNotNull();
        org.assertj.core.api.Assertions.assertThat(amqpAdmin.getQueueInfo("ql.dlq.bp-topology"))
                .isNotNull();
        assertDeadLetterExchangeExists();
    }

    /**
     * Rows that predate broker wiring (inserted while the broker was down, or
     * before this feature existed) are declared by the startup sync instead
     * of crashing the boot.
     */
    @Test
    void startupSyncDeclaresTopologyForPreExistingRows() {
        queueRepository.saveAndFlush(new QueueConfiguration("bp-preexisting", null));
        org.assertj.core.api.Assertions.assertThat(amqpAdmin.getQueueInfo("ql.bp-preexisting"))
                .isNull();

        brokerStartupSync.run(null);

        org.assertj.core.api.Assertions.assertThat(amqpAdmin.getQueueInfo("ql.bp-preexisting"))
                .isNotNull();
        org.assertj.core.api.Assertions.assertThat(amqpAdmin.getQueueInfo("ql.dlq.bp-preexisting"))
                .isNotNull();
    }

    @Test
    void deleteRemovesBrokerQueues() throws Exception {
        UUID queueId = createQueue("bp-delete");
        org.assertj.core.api.Assertions.assertThat(amqpAdmin.getQueueInfo("ql.bp-delete"))
                .isNotNull();

        mockMvc.perform(delete("/api/queues/{id}", queueId))
                .andExpect(status().isNoContent());

        org.assertj.core.api.Assertions.assertThat(amqpAdmin.getQueueInfo("ql.bp-delete"))
                .isNull();
        org.assertj.core.api.Assertions.assertThat(amqpAdmin.getQueueInfo("ql.dlq.bp-delete"))
                .isNull();
    }

    @Test
    void purgeClearsBrokerBacklogTogetherWithRows() throws Exception {
        UUID queueId = createQueue("bp-purge");
        for (int i = 1; i <= 3; i++) {
            mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"idempotencyKey\":\"p" + i + "\",\"payload\":\"{}\"}"))
                    .andExpect(status().isCreated());
        }
        assertReadyMessages("ql.bp-purge", 3);

        mockMvc.perform(delete("/api/queues/{id}/messages", queueId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.purged").value(3));

        assertReadyMessages("ql.bp-purge", 0);
        org.assertj.core.api.Assertions.assertThat(messageRecordRepository.countByQueueId(queueId))
                .isZero();
    }

    /**
     * A mandatory publish the broker cannot route (the work queue vanished)
     * must fail with 503 and leave the row replayable, instead of reporting
     * success for a payload the broker discarded — and the retry after the
     * topology heals must deliver it.
     */
    @Test
    void publishToAMissingWorkQueueFailsAndTheRowStaysReplayable() throws Exception {
        UUID queueId = createQueue("bp-unroutable");
        amqpAdmin.deleteQueue("ql.bp-unroutable", false, false);

        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"ur-1\",\"payload\":\"survivor\"}"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("BROKER_UNAVAILABLE"));

        MessageRecord record = messageRecordRepository
                .findByQueueIdAndIdempotencyKey(queueId, "ur-1").orElseThrow();
        org.assertj.core.api.Assertions.assertThat(record.getState())
                .as("an unroutable send must not report the message as queued")
                .isEqualTo(MessageState.PUBLISHED);

        // topology heals (startup sync / restore does this) and the retry
        // with the same idempotency key re-sends the stored row
        brokerStartupSync.run(null);
        mockMvc.perform(post("/api/queues/{id}/messages", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"idempotencyKey\":\"ur-1\",\"payload\":\"survivor\"}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("QUEUED"));

        assertReadyMessages("ql.bp-unroutable", 1);
    }

    /** Passive declare proves the shared DLX exists (throws if it does not). */
    private void assertDeadLetterExchangeExists() {
        Boolean declared = rabbitTemplate.execute(channel -> {
            channel.exchangeDeclarePassive(BrokerTopology.DEAD_LETTER_EXCHANGE);
            return true;
        });
        org.assertj.core.api.Assertions.assertThat(declared).isTrue();
    }

    private void assertReadyMessages(String brokerQueue, int expected) {
        org.springframework.amqp.core.QueueInformation info = amqpAdmin.getQueueInfo(brokerQueue);
        org.assertj.core.api.Assertions.assertThat(info)
                .as("broker queue %s must exist", brokerQueue)
                .isNotNull();
        org.assertj.core.api.Assertions.assertThat(info.getMessageCount())
                .as("ready messages in %s", brokerQueue)
                .isEqualTo(expected);
    }

    private UUID createQueue(String name) throws Exception {
        MvcResult result = mockMvc.perform(post("/api/queues")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"name\":\"" + name + "\"}"))
                .andExpect(status().isCreated())
                .andReturn();
        return UUID.fromString(
                objectMapper.readTree(result.getResponse().getContentAsString())
                        .get("id").asText());
    }
}
