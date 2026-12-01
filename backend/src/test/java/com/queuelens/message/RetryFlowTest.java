package com.queuelens.message;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.queuelens.AbstractIntegrationTest;
import com.queuelens.consumer.ConsumerRuntime;
import com.queuelens.consumer.DefaultMessageProcessor;
import com.queuelens.consumer.MessageProcessor;
import com.queuelens.consumer.MessageProcessingException;
import com.queuelens.deadletter.DeadLetterRecord;
import com.queuelens.deadletter.DeadLetterRecordRepository;
import com.queuelens.deadletter.DeadLetterState;
import com.queuelens.history.AuditEvent;
import com.queuelens.history.AuditEventRepository;
import com.queuelens.queue.QueueConfiguration;
import com.queuelens.queue.QueueConfigurationRepository;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.QueueInformation;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Retry flow end to end: a failed attempt under a retry policy parks the
 * message {@code RETRY_PENDING} with the policy's backoff as its due time,
 * the scheduled poll re-publishes due retries on {@code ACTIVE} queues only,
 * a message that keeps failing exhausts its policy and is dead-lettered with
 * its cause, and two concurrent claims of the same retry produce exactly one
 * re-queue.
 *
 * <p>This class runs the scheduler on a 100 ms interval (the test profile
 * otherwise parks it for an hour) so the wiring is exercised for real; the
 * nested {@link FailOnceProcessorConfiguration} makes the first attempt of a
 * payload fail and every later one succeed. Synchronisation uses Awaitility
 * conditions on real state — never fixed sleeps.</p>
 */
@AutoConfigureMockMvc
@SpringBootTest(properties = "queuelens.retry.poll-interval-ms=100")
class RetryFlowTest extends AbstractIntegrationTest {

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
    private AuditEventRepository auditEventRepository;

    @Autowired
    private ConsumerRuntime consumerRuntime;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @BeforeEach
    void isolateQueues() {
        consumerRuntime.stopAll();
        deadLetterRecordRepository.deleteAll();
        messageRecordRepository.deleteAll();
        queueRepository.deleteAll();
    }

    /**
     * The happy retry loop: attempt 1 fails under a policy, the row parks
     * {@code RETRY_PENDING} with a due time exactly one backoff after the
     * failure, the scheduled poll re-publishes it, and attempt 2 succeeds.
     */
    @Test
    void firstFailureParksARetryThatIsRepublishedUntilItSucceeds() throws Exception {
        UUID queueId = createQueue("rf-retry");
        putRetryPolicy(queueId, "{\"maxAttempts\":3,\"backoffStrategy\":\"FIXED\","
                + "\"initialBackoffMs\":2000,\"maxBackoffMs\":2000,\"multiplier\":1.0}");
        publish(queueId, "rf-1", "{\"step\":\"retry-until-ok\"}");
        startConsumer(queueId);

        MessageRecord record = messageRecordRepository
                .findByQueueIdAndIdempotencyKey(queueId, "rf-1").orElseThrow();

        Awaitility.await("first attempt failed and the row parked RETRY_PENDING")
                .atMost(TIMEOUT)
                .until(() -> stateOf(record) == MessageState.RETRY_PENDING);

        MessageRecord parked = reload(record);
        assertThat(parked.getAttemptCount()).isEqualTo(1);
        assertThat(parked.getLastError()).contains("first-attempt failure");
        assertThat(parked.getNextRetryAt()).isNotNull();

        // The due time is the failure instant plus the policy's FIXED backoff.
        ProcessingAttempt firstAttempt =
                attemptRepository.findAttemptsForMessage(record.getId()).getFirst();
        assertThat(firstAttempt.getOutcome())
                .isEqualTo(ProcessingAttempt.AttemptOutcome.FAILURE);
        long backoffMs = parked.getNextRetryAt().toEpochMilli()
                - firstAttempt.getFinishedAt().toEpochMilli();
        assertThat(backoffMs).as("due time = failure + 2000 ms backoff")
                .isBetween(1900L, 2100L);

        // The poll re-publishes the due row; the consumer's second attempt
        // succeeds and the message finishes for good.
        Awaitility.await("message acknowledged after its retry")
                .atMost(TIMEOUT)
                .until(() -> stateOf(record) == MessageState.ACKNOWLEDGED);

        MessageRecord done = reload(record);
        assertThat(done.getAttemptCount()).isEqualTo(2);
        assertThat(done.getNextRetryAt()).isNull();
        assertThat(done.getLastError()).isNull();

        List<ProcessingAttempt> attempts =
                attemptRepository.findAttemptsForMessage(record.getId());
        assertThat(attempts).hasSize(2);
        assertThat(attempts.getFirst().getOutcome())
                .isEqualTo(ProcessingAttempt.AttemptOutcome.FAILURE);
        assertThat(attempts.getLast().getOutcome())
                .isEqualTo(ProcessingAttempt.AttemptOutcome.SUCCESS);

        // Nothing was dead-lettered and the broker queue has drained.
        assertThat(deadLetterRecordRepository
                .findByBrokerMessageId(record.getBrokerMessageId())).isEmpty();
        awaitReadyMessages("ql.rf-retry", 0);
    }

    /**
     * {@code maxAttempts} counts every attempt including the first: with a
     * policy of 2, the second failure exhausts it, the message is
     * dead-lettered with its cause, and both attempts are recorded as
     * failures.
     */
    @Test
    void exhaustedRetriesDeadLetterTheMessageWithItsCause() throws Exception {
        UUID queueId = createQueue("rf-exhaust");
        putRetryPolicy(queueId, "{\"maxAttempts\":2,\"backoffStrategy\":\"FIXED\","
                + "\"initialBackoffMs\":50,\"maxBackoffMs\":50,\"multiplier\":1.0}");
        // The fault marker fails on every attempt (honoured by the processor).
        publish(queueId, "rf-x", "{\"__ql_fail\":true}");
        startConsumer(queueId);

        MessageRecord record = messageRecordRepository
                .findByQueueIdAndIdempotencyKey(queueId, "rf-x").orElseThrow();

        Awaitility.await("message dead-lettered after exhausting its retries")
                .atMost(TIMEOUT)
                .until(() -> stateOf(record) == MessageState.DEAD_LETTERED);

        MessageRecord dead = reload(record);
        assertThat(dead.getAttemptCount()).isEqualTo(2);
        assertThat(dead.getNextRetryAt()).isNull();
        assertThat(dead.getLastError()).contains("__ql_fail");

        List<ProcessingAttempt> attempts =
                attemptRepository.findAttemptsForMessage(record.getId());
        assertThat(attempts).hasSize(2);
        assertThat(attempts).allSatisfy(attempt -> {
            assertThat(attempt.getOutcome())
                    .isEqualTo(ProcessingAttempt.AttemptOutcome.FAILURE);
            assertThat(attempt.getFinishedAt()).isNotNull();
        });

        DeadLetterRecord parked = deadLetterRecordRepository
                .findByBrokerMessageId(record.getBrokerMessageId()).orElseThrow();
        assertThat(parked.getState()).isEqualTo(DeadLetterState.PARKED);
        assertThat(parked.getFailureReason()).contains("__ql_fail");
        assertThat(parked.getSourceMessageId()).isEqualTo(record.getId());
        assertThat(parked.getRetryCount()).isEqualTo(1);

        // The dead-letter committed before the delivery was acknowledged, so
        // neither broker queue keeps a copy: the database is the control
        // plane the DLQ view reads from.
        awaitReadyMessages("ql.rf-exhaust", 0);
        assertThat(readyMessages("ql.dlq.rf-exhaust")).isZero();
        assertThat(auditFor(queueId)).anyMatch(event -> event.getAction()
                == AuditEvent.AuditAction.MESSAGE_DEAD_LETTERED);
    }

    /**
     * The poll only re-publishes retries of {@code ACTIVE} queues: a due row
     * on a paused queue survives several ticks untouched, and resuming the
     * queue releases it (no consumer runs here, so it stops at {@code QUEUED}).
     */
    @Test
    void aDueRetryOnAPausedQueueIsNotRepublishedUntilItResumes() throws Exception {
        UUID queueId = createQueue("rf-paused");
        MessageRecord record = parkDueRetry(queueId, "rf-p", Instant.now());
        mockMvc.perform(post("/api/queues/{id}/pause", queueId))
                .andExpect(status().isOk());

        // Several 100 ms ticks pass while the row is due; none may publish it.
        Awaitility.await("scheduled polls have had the chance to run")
                .pollDelay(Duration.ofMillis(600))
                .until(() -> stateOf(record) == MessageState.RETRY_PENDING);

        assertThat(reload(record).getNextRetryAt())
                .as("a skipped retry keeps its due time")
                .isEqualTo(record.getNextRetryAt());
        assertThat(readyMessages("ql.rf-paused")).isZero();

        // Resuming the queue releases the parked retry on the next tick.
        mockMvc.perform(post("/api/queues/{id}/resume", queueId))
                .andExpect(status().isOk());
        Awaitility.await("retry re-published after the queue resumed")
                .atMost(TIMEOUT)
                .until(() -> stateOf(record) == MessageState.QUEUED);
        awaitReadyMessages("ql.rf-paused", 1);
        assertThat(reload(record).getNextRetryAt()).isNull();
    }

    /**
     * The 100 ms wiring itself: with no consumer running at all, a due retry
     * moves {@code RETRY_PENDING -> QUEUED} purely because the scheduled poll
     * fired, and the broker holds exactly the re-published copy.
     */
    @Test
    void scheduledPollRepublishesDueRetriesWithoutAnyConsumer() throws Exception {
        UUID queueId = createQueue("rf-wiring");
        MessageRecord record = parkDueRetry(queueId, "rf-w", Instant.now());

        Awaitility.await("scheduled poll re-published the due retry")
                .atMost(TIMEOUT)
                .until(() -> stateOf(record) == MessageState.QUEUED);

        MessageRecord requeued = reload(record);
        assertThat(requeued.getNextRetryAt()).isNull();
        assertThat(requeued.getQueuedAt()).isNotNull();
        assertThat(requeued.getAttemptCount()).isEqualTo(1);
        awaitReadyMessages("ql.rf-wiring", 1);
    }

    /**
     * Two concurrent claims of the same due retry (a tick racing another
     * tick, or a tick racing the consumer): the conditional update lets
     * exactly one transition win, so a retry can never be queued twice.
     */
    @Test
    void concurrentClaimsOfTheSameDueRetryProduceExactlyOneQueuedTransition()
            throws Exception {
        UUID queueId = createQueue("rf-race");
        // Due far in the future: the background poll ignores this row, so only
        // the two racing claims below can move it.
        MessageRecord record = parkDueRetry(queueId, "rf-r",
                Instant.now().plus(Duration.ofHours(1)));

        CyclicBarrier barrier = new CyclicBarrier(2);
        Callable<Integer> claim = () -> {
            barrier.await(5, TimeUnit.SECONDS);
            Integer claimed = transactionTemplate.execute(status ->
                    messageRecordRepository.markQueuedIfRetrying(record.getId(),
                            Instant.now()));
            return claimed == null ? 0 : claimed;
        };
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Integer> first = pool.submit(claim);
            Future<Integer> second = pool.submit(claim);
            int transitions = first.get(10, TimeUnit.SECONDS)
                    + second.get(10, TimeUnit.SECONDS);
            assertThat(transitions).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }

        MessageRecord reloaded = reload(record);
        assertThat(reloaded.getState()).isEqualTo(MessageState.QUEUED);
        assertThat(reloaded.getNextRetryAt()).isNull();
        assertThat(reloaded.getQueuedAt()).isNotNull();
    }

    // --- helpers ----------------------------------------------------------

    /** The row's current state, re-read from the database. */
    private MessageState stateOf(MessageRecord record) {
        return messageRecordRepository.findById(record.getId())
                .map(MessageRecord::getState)
                .orElse(null);
    }

    private MessageRecord reload(MessageRecord record) {
        return messageRecordRepository.findById(record.getId()).orElseThrow();
    }

    /**
     * Parks a row exactly as a failed attempt under a policy leaves it:
     * {@code RETRY_PENDING} with its due time. The scheduler-focused tests
     * use this directly; the end-to-end tests produce the same state through
     * a real consumer failure.
     */
    private MessageRecord parkDueRetry(UUID queueId, String key, Instant dueAt) {
        // TIMESTAMPTZ stores microseconds; truncate so the value survives the
        // round trip unchanged and the test can compare it for equality.
        Instant due = dueAt.truncatedTo(java.time.temporal.ChronoUnit.MICROS);
        QueueConfiguration queue = queueRepository.findById(queueId).orElseThrow();
        MessageRecord record = messageRecordRepository.saveAndFlush(new MessageRecord(
                queue, UUID.randomUUID().toString(), key, "{\"parked\":true}", Instant.now()));
        record.setState(MessageState.RETRY_PENDING);
        record.setAttemptCount(1);
        record.setNextRetryAt(due);
        record.setLastError("Simulated failure parked for retry");
        return messageRecordRepository.saveAndFlush(record);
    }

    private void startConsumer(UUID queueId) {
        consumerRuntime.start(queueRepository.findById(queueId).orElseThrow());
    }

    private void putRetryPolicy(UUID queueId, String json) throws Exception {
        mockMvc.perform(put("/api/queues/{id}/retry-policy", queueId)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(json))
                .andExpect(status().isOk());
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
        return UUID.fromString(
                objectMapper.readTree(result.getResponse().getContentAsString())
                        .get("id").asText());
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

    private List<AuditEvent> auditFor(UUID queueId) {
        return auditEventRepository.findAll().stream()
                .filter(event -> queueId.equals(event.getTargetId()))
                .toList();
    }

    /**
     * Fails the first delivery of every payload — so the retry under test can
     * succeed on its second attempt — while honouring the standard fault
     * markers, which must fail on <i>every</i> attempt (that is how the
     * exhaustion test drives the policy to its limit).
     */
    @TestConfiguration
    static class FailOnceProcessorConfiguration {

        @Bean
        @Primary
        MessageProcessor failOnceMessageProcessor(ObjectMapper objectMapper) {
            DefaultMessageProcessor markers = new DefaultMessageProcessor(objectMapper);
            return new MessageProcessor() {
                private final Set<String> failed = ConcurrentHashMap.newKeySet();

                @Override
                public void process(String queueName, long processingDelayMs, String payload)
                        throws MessageProcessingException {
                    if (payload.contains(DefaultMessageProcessor.FAILURE_MARKER)
                            || payload.contains(DefaultMessageProcessor.CRASH_MARKER)) {
                        markers.process(queueName, processingDelayMs, payload);
                        return;
                    }
                    if (failed.add(queueName + ' ' + payload)) {
                        throw new MessageProcessingException(
                                "Simulated first-attempt failure on queue '" + queueName + "'");
                    }
                }
            };
        }
    }
}
