package com.queuelens.exception;

import org.springframework.http.HttpStatus;

/**
 * Base class for application exceptions mapped by {@code GlobalExceptionHandler}.
 * Subclasses carry a stable error code so API clients can branch on it.
 */
public abstract class ApiException extends RuntimeException {

    private final String code;

    protected ApiException(String code, String message) {
        super(message);
        this.code = code;
    }

    protected ApiException(String code, String message, Throwable cause) {
        super(message, cause);
        this.code = code;
    }

    public String getCode() {
        return code;
    }

    public abstract HttpStatus status();
}
