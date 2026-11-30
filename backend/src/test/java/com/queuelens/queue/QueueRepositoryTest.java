package com.queuelens.queue;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.annotation.Transactional;

import com.queuelens.AbstractIntegrationTest;
import com.queuelens.message.MessageRecord;
import com.queuelens.message.MessageRecordRepository;
import com.queuelens.message.MessageState;

/**
 * Repository-level tests. Booting the context with {@code ddl-auto: validate}
 * also proves the Flyway migration matches the JPA mappings exactly.
 */
@Transactional
class QueueRepositoryTest extends AbstractIntegrationTest {

    @Autowired
    private QueueConfigurationRepository queues;

    @Autowired
    private MessageRecordRepository messages;

    private QueueConfiguration newQueue(String name) {
        QueueConfiguration queue = new QueueConfiguration(name, "test queue " + name);
        queue.setRetryPolicy(new RetryPolicy(queue, 5, BackoffStrategy.EXPONENTIAL, 250, 8000, 2.0));
        return queues.save(queue);
    }

    @Test
    void createsQueueWithRetryPolicyAndRoundTrips() {
        QueueConfiguration saved = newQueue("orders");

        Optional<QueueConfiguration> loaded = queues.findByIdWithRetryPolicy(saved.getId());
        assertThat(loaded).isPresent();
        assertThat(loaded.get().getName()).isEqualTo("orders");
        assertThat(loaded.get().getStatus()).isEqualTo(QueueStatus.ACTIVE);
        assertThat(loaded.get().getRetryPolicy()).isNotNull();
        assertThat(loaded.get().getRetryPolicy().getMaxAttempts()).isEqualTo(5);
        assertThat(loaded.get().getRetryPolicy().getBackoffStrategy()).isEqualTo(BackoffStrategy.EXPONENTIAL);
    }

    @Test
    void enforcesUniqueQueueNames() {
        newQueue("payments");
        org.junit.jupiter.api.Assertions.assertThrows(
                org.springframework.dao.DataIntegrityViolationException.class,
                () -> {
                    queues.saveAndFlush(new QueueConfiguration("payments", "duplicate"));
                });
    }

    @Test
    void computesExponentialBackoffWithCap() {
        RetryPolicy policy = new RetryPolicy(newQueue("backoff"), 10, BackoffStrategy.EXPONENTIAL,
                100, 1000, 2.0);
        assertThat(policy.backoffDelayFor(1)).isEqualTo(100);
        assertThat(policy.backoffDelayFor(2)).isEqualTo(200);
        assertThat(policy.backoffDelayFor(3)).isEqualTo(400);
        assertThat(policy.backoffDelayFor(4)).isEqualTo(800);
        assertThat(policy.backoffDelayFor(5)).isEqualTo(1000); // capped
        assertThat(policy.backoffDelayFor(9)).isEqualTo(1000); // cap holds, no overflow
    }

    @Test
    void computesFixedBackoff() {
        RetryPolicy policy = new RetryPolicy(newQueue("fixed"), 3, BackoffStrategy.FIXED, 500, 5000, 2.0);
        assertThat(policy.backoffDelayFor(1)).isEqualTo(500);
        assertThat(policy.backoffDelayFor(7)).isEqualTo(500);
    }

    @Test
    void rejectsInvalidBackoffAttemptNumbers() {
        RetryPolicy policy = new RetryPolicy(newQueue("guard"), 3, BackoffStrategy.FIXED, 500, 5000, 2.0);
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class,
                () -> policy.backoffDelayFor(0));
    }

    @Test
    void messageStateConstraintsHoldAtDatabaseLevel() {
        QueueConfiguration queue = newQueue("stateful");
        MessageRecord message = new MessageRecord(queue, java.util.UUID.randomUUID().toString(),
                "key-1", "{\"a\":1}", java.time.Instant.now());
        message.setState(MessageState.ACKNOWLEDGED);
        messages.save(message);

        List<MessageRecord> byState = messages.findByQueueIdAndStateOrderByPublishedAtAsc(
                queue.getId(), MessageState.ACKNOWLEDGED);
        assertThat(byState).hasSize(1);
        assertThat(messages.countByQueueIdAndState(queue.getId(), MessageState.PROCESSING)).isZero();
        assertThat(messages.countByQueueIdAndStateIn(queue.getId(),
                List.of(MessageState.ACKNOWLEDGED, MessageState.PROCESSING))).isEqualTo(1);
    }

    @Test
    void enforcesIdempotencyKeyUniquenessPerQueue() {
        QueueConfiguration queue = newQueue("idem");
        MessageRecord first = new MessageRecord(queue, java.util.UUID.randomUUID().toString(),
                "dup-key", "{}", java.time.Instant.now());
        messages.save(first);

        assertThat(messages.existsByQueueIdAndIdempotencyKey(queue.getId(), "dup-key")).isTrue();

        MessageRecord duplicate = new MessageRecord(queue, java.util.UUID.randomUUID().toString(),
                "dup-key", "{\"retry\":true}", java.time.Instant.now());
        org.junit.jupiter.api.Assertions.assertThrows(
                org.springframework.dao.DataIntegrityViolationException.class,
                () -> messages.saveAndFlush(duplicate));
        // The unique constraint aborts the transaction; further queries must not
        // run in this test method — the assertion above proves the key exists.
    }

    @Test
    void pauseAndResumeToggleStatus() {
        QueueConfiguration queue = newQueue("toggle");
        queue.setStatus(QueueStatus.PAUSED);
        queues.save(queue);

        assertThat(queues.countByStatus(QueueStatus.PAUSED)).isEqualTo(1);
        assertThat(queues.findById(queue.getId()).orElseThrow().isActive()).isFalse();

        queue.setStatus(QueueStatus.ACTIVE);
        queues.save(queue);
        assertThat(queues.findById(queue.getId()).orElseThrow().isActive()).isTrue();
    }
}
