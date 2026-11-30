package com.queuelens.exception;

import java.time.Instant;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.ConstraintViolationException;

/**
 * Maps exceptions to the consistent error envelope:
 * {@code {timestamp, status, error, code, message, path, violations}}.
 * Unexpected exceptions are logged with full detail but never leak internals
 * to the client.
 */
@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(ApiException.class)
    public ResponseEntity<Envelope> handleApi(ApiException ex, HttpServletRequest request) {
        if (ex.status().is5xxServerError()) {
            log.warn("Handled {} on {}: {}", ex.getCode(), request.getRequestURI(), ex.getMessage());
        }
        return envelope(ex.status(), ex.getCode(), ex.getMessage(), request, List.of());
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<Envelope> handleValidation(MethodArgumentNotValidException ex,
                                                     HttpServletRequest request) {
        List<Violation> violations = ex.getBindingResult().getFieldErrors().stream()
                .map(this::toViolation)
                .toList();
        String message = violations.isEmpty()
                ? "Validation failed"
                : violations.getFirst().field() + ": " + violations.getFirst().message();
        return envelope(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED", message, request, violations);
    }

    @ExceptionHandler(ConstraintViolationException.class)
    public ResponseEntity<Envelope> handleConstraintViolation(ConstraintViolationException ex,
                                                              HttpServletRequest request) {
        List<Violation> violations = ex.getConstraintViolations().stream()
                .map(v -> new Violation(v.getPropertyPath().toString(), v.getMessage()))
                .toList();
        return envelope(HttpStatus.BAD_REQUEST, "VALIDATION_FAILED", "Validation failed",
                request, violations);
    }

    /**
     * Unique-constraint and FK violations mean the request collided with data
     * that already exists — a client-side conflict, not a server fault.
     */
    @ExceptionHandler(DataIntegrityViolationException.class)
    public ResponseEntity<Envelope> handleDataConflict(DataIntegrityViolationException ex,
                                                       HttpServletRequest request) {
        return envelope(HttpStatus.CONFLICT, "DATA_CONFLICT",
                "The request conflicts with existing data", request, List.of());
    }

    @ExceptionHandler({HttpMessageNotReadableException.class, MethodArgumentTypeMismatchException.class})
    public ResponseEntity<Envelope> handleMalformed(Exception ex, HttpServletRequest request) {
        String detail = ex instanceof MethodArgumentTypeMismatchException mismatch
                ? "Invalid value for parameter '" + mismatch.getName() + "'"
                : "Request body is malformed or contains invalid values";
        return envelope(HttpStatus.BAD_REQUEST, "MALFORMED_REQUEST", detail, request, List.of());
    }

    @ExceptionHandler(NoResourceFoundException.class)
    public ResponseEntity<Envelope> handleNoResource(NoResourceFoundException ex,
                                                     HttpServletRequest request) {
        return envelope(HttpStatus.NOT_FOUND, "NOT_FOUND", "Resource not found", request, List.of());
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<Envelope> handleUnexpected(Exception ex, HttpServletRequest request) {
        log.error("Unhandled exception on {} {}", request.getMethod(), request.getRequestURI(), ex);
        return envelope(HttpStatus.INTERNAL_SERVER_ERROR, "INTERNAL_ERROR",
                "An unexpected error occurred", request, List.of());
    }

    private Violation toViolation(FieldError error) {
        return new Violation(error.getField(), error.getDefaultMessage());
    }

    private ResponseEntity<Envelope> envelope(HttpStatus status, String code, String message,
                                              HttpServletRequest request, List<Violation> violations) {
        Envelope body = new Envelope(Instant.now(), status.value(),
                status.getReasonPhrase(), code, message, request.getRequestURI(), violations);
        return ResponseEntity.status(status).body(body);
    }

    public record Violation(String field, String message) {
    }

    public record Envelope(
            Instant timestamp,
            int status,
            String error,
            String code,
            String message,
            String path,
            List<Violation> violations
    ) {
    }
}
