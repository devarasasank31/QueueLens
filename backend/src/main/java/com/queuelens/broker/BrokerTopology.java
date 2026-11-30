package com.queuelens.broker;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.AmqpException;
import org.springframework.stereotype.Component;

import com.queuelens.exception.BrokerUnavailableException;

/**
 * RabbitMQ topology for a QueueLens queue.
 *
 * <p>Each logical queue {@code name} maps to a durable work queue
 * {@code ql.<name>} that dead-letters into {@code ql.dlq.<name>} through the
 * shared direct exchange {@code ql.dlx}. All declarations are idempotent, so
 * they can run on startup, on queue creation/restoration, and before
 * operations that need the queue to exist.</p>
 */
@Component
public class BrokerTopology {

    public static final String DEAD_LETTER_EXCHANGE = "ql.dlx";

    private final AmqpAdmin amqpAdmin;

    public BrokerTopology(AmqpAdmin amqpAdmin) {
        this.amqpAdmin = amqpAdmin;
    }

    public static String workQueueName(String queueName) {
        return "ql." + queueName;
    }

    public static String deadLetterQueueName(String queueName) {
        return "ql.dlq." + queueName;
    }

    /** Declares (idempotently) the work queue, its DLQ, the DLX, and the binding. */
    public void declare(String queueName) {
        String work = workQueueName(queueName);
        String dlq = deadLetterQueueName(queueName);
        try {
            Queue workQueue = new Queue(work, true, false, false,
                    java.util.Map.of(
                            "x-dead-letter-exchange", DEAD_LETTER_EXCHANGE,
                            "x-dead-letter-routing-key", dlq));
            Queue deadLetterQueue = new Queue(dlq, true);
            DirectExchange deadLetterExchange = new DirectExchange(DEAD_LETTER_EXCHANGE, true, false);
            Binding binding = BindingBuilder.bind(deadLetterQueue)
                    .to(deadLetterExchange).with(dlq);

            amqpAdmin.declareQueue(workQueue);
            amqpAdmin.declareQueue(deadLetterQueue);
            amqpAdmin.declareExchange(deadLetterExchange);
            amqpAdmin.declareBinding(binding);
        } catch (AmqpException ex) {
            throw new BrokerUnavailableException(
                    "Could not declare broker topology for queue '" + queueName + "': "
                            + ex.getMessage());
        }
    }

    /**
     * Removes the work queue and its DLQ, messages included
     * ({@code ifUnused=false, ifEmpty=false} so deletion succeeds even when
     * the backlog is non-empty or consumers are attached).
     */
    public void remove(String queueName) {
        try {
            amqpAdmin.deleteQueue(workQueueName(queueName), false, false);
            amqpAdmin.deleteQueue(deadLetterQueueName(queueName), false, false);
        } catch (AmqpException ex) {
            throw new BrokerUnavailableException(
                    "Could not remove broker queues for '" + queueName + "': " + ex.getMessage());
        }
    }

    /** Drops everything currently waiting in the work queue. */
    public void purge(String queueName) {
        try {
            amqpAdmin.purgeQueue(workQueueName(queueName), false);
        } catch (AmqpException ex) {
            throw new BrokerUnavailableException(
                    "Could not purge broker queue '" + queueName + "': " + ex.getMessage());
        }
    }

    /** Best-effort declaration used at startup: broker outages must not crash boot. */
    public boolean tryDeclare(String queueName) {
        try {
            declare(queueName);
            return true;
        } catch (BrokerUnavailableException ex) {
            return false;
        }
    }
}
