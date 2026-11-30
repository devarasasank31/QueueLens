package com.queuelens.exception;

import org.springframework.http.HttpStatus;

/** Request is well-formed but semantically invalid for the current state. */
public class ConflictException extends ApiException {

    public ConflictException(String message) {
        super("CONFLICT", message);
    }

    @Override
    public HttpStatus status() {
        return HttpStatus.CONFLICT;
    }
}
