package com.queuelens.exception;

import org.springframework.http.HttpStatus;

/** Too many requests for an expensive operation (rate limiting). */
public class RateLimitedException extends ApiException {

    public RateLimitedException(String message) {
        super("RATE_LIMITED", message);
    }

    @Override
    public HttpStatus status() {
        return HttpStatus.TOO_MANY_REQUESTS;
    }
}
