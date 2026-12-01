package com.queuelens.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

/**
 * QueueLens' default processing behaviour:
 *
 * <ol>
 *   <li>spends the queue's configured {@code processingDelayMs} — a real,
 *       operator-configured wait that stands in for the time work takes;</li>
 *   <li>fails on demand when the payload carries the fault-injection marker
 *       {@code "__ql_fail": true}, which is how operators (and simulations,
 *       which set it for the configured failure percentage) exercise the
 *       failed/retry/dead-letter paths deterministically.</li>
 * </ol>
 *
 * <p>Non-JSON payloads simply have no marker and process successfully.</p>
 */
@Component
public class DefaultMessageProcessor implements MessageProcessor {

    /** Payload field that requests a processing failure. */
    public static final String FAILURE_MARKER = "__ql_fail";

    private final ObjectMapper objectMapper;

    public DefaultMessageProcessor(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public void process(String queueName, long processingDelayMs, String payload) {
        if (processingDelayMs > 0) {
            try {
                Thread.sleep(processingDelayMs);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new MessageProcessingException(
                        "Processing of a message on queue '" + queueName + "' was interrupted", ex);
            }
        }
        if (failureRequested(payload)) {
            throw new MessageProcessingException(
                    "Payload requested a fault via '" + FAILURE_MARKER + "' on queue '"
                            + queueName + "'");
        }
    }

    private boolean failureRequested(String payload) {
        try {
            JsonNode node = objectMapper.readTree(payload);
            return node != null && node.path(FAILURE_MARKER).asBoolean(false);
        } catch (JsonProcessingException notJson) {
            // Plain-text payloads carry no fault marker.
            return false;
        }
    }
}
