package com.queuelens.exception;

import org.springframework.http.HttpStatus;

/**
 * The message could not be handed to (or confirmed by) the broker. The API
 * returns 503 so clients can retry; the stored message record stays in
 * PUBLISHED state and is re-sent on the next publish with the same
 * idempotency key.
 */
public class BrokerUnavailableException extends ApiException {

    public BrokerUnavailableException(String message) {
        super("BROKER_UNAVAILABLE", message);
    }

    public BrokerUnavailableException(String message, Throwable cause) {
        super("BROKER_UNAVAILABLE", message, cause);
    }

    @Override
    public HttpStatus status() {
        return HttpStatus.SERVICE_UNAVAILABLE;
    }
}
