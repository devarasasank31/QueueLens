package com.queuelens.consumer;

/**
 * An expected, business-level processing failure: the payload was delivered
 * to the processor and the processor rejected it (for example a fault
 * injected by the payload itself). The runtime records the attempt as a
 * {@code FAILURE}, moves the message to {@code FAILED}, and acknowledges the
 * broker delivery so the message is not redelivered in a loop.
 */
public class MessageProcessingException extends RuntimeException {

    public MessageProcessingException(String message) {
        super(message);
    }

    public MessageProcessingException(String message, Throwable cause) {
        super(message, cause);
    }
}
