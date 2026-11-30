package com.queuelens.queue;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.queuelens.AbstractIntegrationTest;
import com.queuelens.exception.ConflictException;
import com.queuelens.history.AuditEvent;
import com.queuelens.history.AuditEventRepository;
import com.queuelens.message.MessageRecordRepository;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

/**
 * Queue lifecycle: pause/resume/retire/restore state machine, audit trail,
 * and optimistic-locking behaviour under real concurrency (threads synchronized
 * with latches, not sleeps).
 */
@AutoConfigureMockMvc
class QueueLifecycleTest extends AbstractIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private QueueService queueService;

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
    void pauseMovesActiveQueueToPausedAndWritesAuditEntry() throws Exception {
        UUID id = createQueue("lifecycle-pause");

        mockMvc.perform(post("/api/queues/{id}/pause", id)
                        .header("X-Actor", "alice")
                        .contentType(MediaType.APPLICATION_JSON))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PAUSED"))
                .andExpect(jsonPath("$.version").value(1));

        List<AuditEvent> events = auditEvents(id);
        org.assertj.core.api.Assertions.assertThat(events)
                .extracting(AuditEvent::getAction)
                .containsExactlyInAnyOrder(AuditEvent.AuditAction.QUEUE_CREATED,
                        AuditEvent.AuditAction.QUEUE_PAUSED);
        org.assertj.core.api.Assertions.assertThat(events)
                .filteredOn(e -> e.getAction() == AuditEvent.AuditAction.QUEUE_PAUSED)
                .first()
                .extracting(AuditEvent::getActor)
                .isEqualTo("alice");
    }

    @Test
    void pauseIsRejectedWhenAlreadyPaused() throws Exception {
        UUID id = createQueue("lifecycle-paused-twice");

        mockMvc.perform(post("/api/queues/{id}/pause", id))
                .andExpect(status().isOk());

        mockMvc.perform(post("/api/queues/{id}/pause", id))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("CONFLICT"))
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.containsString("Cannot pause")));
    }

    @Test
    void resumeIsRejectedWhileQueueIsActive() throws Exception {
        UUID id = createQueue("lifecycle-resume-active");

        mockMvc.perform(post("/api/queues/{id}/resume", id))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.containsString("Cannot resume")));

        mockMvc.perform(get("/api/queues/{id}", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"));
    }

    @Test
    void resumeMovesPausedQueueBackToActive() throws Exception {
        UUID id = createQueue("lifecycle-resume");
        mockMvc.perform(post("/api/queues/{id}/pause", id)).andExpect(status().isOk());

        mockMvc.perform(post("/api/queues/{id}/resume", id).header("X-Actor", "bob"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"))
                .andExpect(jsonPath("$.version").value(2));

        List<AuditEvent> events = auditEvents(id);
        org.assertj.core.api.Assertions.assertThat(events)
                .extracting(AuditEvent::getAction)
                .containsExactlyInAnyOrder(AuditEvent.AuditAction.QUEUE_CREATED,
                        AuditEvent.AuditAction.QUEUE_PAUSED,
                        AuditEvent.AuditAction.QUEUE_RESUMED);
    }

    @Test
    void retireSoftDeletesAndRestoreBringsQueueBack() throws Exception {
        UUID id = createQueue("lifecycle-retire");

        mockMvc.perform(post("/api/queues/{id}/retire", id).header("X-Actor", "carol"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DELETED"));

        // retired queues are still readable (they keep their messages/audit)
        mockMvc.perform(get("/api/queues/{id}", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("DELETED"));

        mockMvc.perform(post("/api/queues/{id}/restore", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("ACTIVE"));

        List<AuditEvent> events = auditEvents(id);
        org.assertj.core.api.Assertions.assertThat(events)
                .extracting(AuditEvent::getAction)
                .containsExactlyInAnyOrder(AuditEvent.AuditAction.QUEUE_CREATED,
                        AuditEvent.AuditAction.QUEUE_RETIRED,
                        AuditEvent.AuditAction.QUEUE_RESTORED);
        org.assertj.core.api.Assertions.assertThat(events)
                .filteredOn(e -> e.getAction() == AuditEvent.AuditAction.QUEUE_RETIRED)
                .first()
                .extracting(AuditEvent::getActor)
                .isEqualTo("carol");
    }

    @Test
    void retireIsRejectedForAlreadyDeletedQueue() throws Exception {
        UUID id = createQueue("lifecycle-retire-twice");
        mockMvc.perform(post("/api/queues/{id}/retire", id)).andExpect(status().isOk());

        mockMvc.perform(post("/api/queues/{id}/retire", id))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.containsString("Cannot retire")));
    }

    @Test
    void restoreIsRejectedForActiveQueue() throws Exception {
        UUID id = createQueue("lifecycle-restore-active");

        mockMvc.perform(post("/api/queues/{id}/restore", id))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.message").value(
                        org.hamcrest.Matchers.containsString("Cannot restore")));
    }

    @Test
    void lifecycleEndpointsReturn404ForUnknownQueue() throws Exception {
        UUID unknown = UUID.randomUUID();
        for (String action : List.of("pause", "resume", "retire", "restore")) {
            mockMvc.perform(post("/api/queues/{id}/{action}", unknown, action))
                    .andExpect(status().isNotFound());
        }
    }

    /**
     * Two operators hit pause at the same instant (released together by a
     * latch). Optimistic locking guarantees exactly one winner: the loser gets
     * a conflict whether it raced on the version column or observed the
     * already-transitioned state. Exactly one audit row must exist afterwards.
     */
    @Test
    void concurrentPausesHaveExactlyOneWinner() throws Exception {
        QueueConfiguration queue = new QueueConfiguration("race-queue", null);
        queueRepository.saveAndFlush(queue);
        UUID id = queue.getId();

        int threads = 2;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            Callable<String> pauseAttempt = () -> {
                ready.countDown();
                if (!start.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("start latch never released");
                }
                try {
                    queueService.pause(id, "racer");
                    return "won";
                } catch (ConflictException expected) {
                    return "conflict";
                }
            };
            List<Future<String>> futures = List.of(pool.submit(pauseAttempt), pool.submit(pauseAttempt));

            org.assertj.core.api.Assertions.assertThat(ready.await(10, TimeUnit.SECONDS))
                    .isTrue();
            start.countDown();

            List<String> outcomes = futures.stream()
                    .map(f -> {
                        try {
                            return f.get(10, TimeUnit.SECONDS);
                        } catch (Exception ex) {
                            throw new AssertionError("pause attempt failed", ex);
                        }
                    })
                    .toList();

            org.assertj.core.api.Assertions.assertThat(outcomes)
                    .containsExactlyInAnyOrder("won", "conflict");

            QueueResponse after = queueService.get(id);
            org.assertj.core.api.Assertions.assertThat(after.status()).isEqualTo(QueueStatus.PAUSED);
            org.assertj.core.api.Assertions.assertThat(after.version()).isEqualTo(1);

            org.assertj.core.api.Assertions.assertThat(auditEvents(id))
                    .extracting(AuditEvent::getAction)
                    .containsExactly(AuditEvent.AuditAction.QUEUE_PAUSED);
        } finally {
            pool.shutdownNow();
        }
    }

    private List<AuditEvent> auditEvents(UUID queueId) {
        return auditEventRepository.findByTargetTypeAndTargetIdOrderByOccurredAtDesc(
                "QUEUE", queueId);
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
