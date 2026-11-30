package com.queuelens.exception;

import org.springframework.http.HttpStatus;

/** Business rule violated (e.g. publishing to a paused queue). */
public class BusinessException extends ApiException {

    public BusinessException(String message) {
        super("BUSINESS_RULE_VIOLATION", message);
    }

    public BusinessException(String code, String message) {
        super(code, message);
    }

    @Override
    public HttpStatus status() {
        return HttpStatus.UNPROCESSABLE_ENTITY;
    }
}
