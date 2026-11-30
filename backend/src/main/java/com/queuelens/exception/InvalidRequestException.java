package com.queuelens.exception;

import org.springframework.http.HttpStatus;

/** Request syntax was valid but a parameter value is not acceptable. */
public class InvalidRequestException extends ApiException {

    public InvalidRequestException(String message) {
        super("INVALID_REQUEST", message);
    }

    @Override
    public HttpStatus status() {
        return HttpStatus.BAD_REQUEST;
    }
}
