package com.queuelens.consumer;

/**
 * The unit of "work" a QueueLens consumer performs for one delivery.
 *
 * <p>The default implementation simulates the work with the queue's
 * configured {@code processingDelayMs} and honours the payload's fault
 * injection marker; other implementations (scenarios, simulations) can be
 * registered as Spring beans to change what processing means.</p>
 */
public interface MessageProcessor {

    /**
     * Processes one message payload.
     *
     * @param queueName         the logical QueueLens queue being consumed
     * @param processingDelayMs configured simulated processing time
     * @param payload           the message payload as published
     * @throws MessageProcessingException when the message cannot be processed
     *         (expected failure — recorded as a failed attempt)
     */
    void process(String queueName, long processingDelayMs, String payload)
            throws MessageProcessingException;
}
