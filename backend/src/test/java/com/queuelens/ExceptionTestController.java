package com.queuelens;

import com.queuelens.exception.BusinessException;
import com.queuelens.exception.ConflictException;
import com.queuelens.exception.NotFoundException;
import com.queuelens.exception.RateLimitedException;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/**
 * Probe controller exercising each exception path handled by
 * {@link GlobalExceptionHandler}.
 */
@RestController
@RequestMapping("/probe")
public class ExceptionTestController {

    @GetMapping("/missing")
    void missing() {
        throw NotFoundException.of("Queue", "123");
    }

    @GetMapping("/conflict")
    void conflict() {
        throw new ConflictException("Queue already exists");
    }

    @GetMapping("/business")
    void business() {
        throw new BusinessException("Queue is paused");
    }

    @GetMapping("/limited")
    void limited() {
        throw new RateLimitedException("Too many publishes");
    }

    @GetMapping("/data-conflict")
    void dataConflict() {
        throw new org.springframework.dao.DataIntegrityViolationException(
                "duplicate key value violates unique constraint");
    }

    @GetMapping("/boom")
    void boom() {
        throw new IllegalStateException("secret-token-should-not-leak happened here");
    }

    @PostMapping("/validate")
    void validate(@Valid @RequestBody ProbeRequest request) {
        // no-op: validation runs before entry
    }

    record ProbeRequest(@NotBlank @Size(max = 120) String name) {
    }
}
