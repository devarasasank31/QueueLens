package com.queuelens.queue;

import java.util.UUID;

import jakarta.validation.Valid;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/**
 * Retry policy API for one queue. {@code GET} reports 404 until a policy is
 * configured (there is no implicit default), {@code PUT} creates or replaces
 * it, {@code DELETE} returns the queue to manual failure handling. Every
 * mutation accepts the optional {@code X-Actor} header (default
 * {@code system}) recorded in the audit trail.
 */
@RestController
@RequestMapping("/api/queues/{id}/retry-policy")
public class RetryPolicyController {

    static final String ACTOR_HEADER = "X-Actor";
    static final String DEFAULT_ACTOR = "system";

    private final RetryPolicyService retryPolicyService;

    public RetryPolicyController(RetryPolicyService retryPolicyService) {
        this.retryPolicyService = retryPolicyService;
    }

    /** 404 until a policy has been configured for the queue. */
    @GetMapping
    public RetryPolicyResponse get(@PathVariable UUID id) {
        return retryPolicyService.get(id);
    }

    /** Creates or replaces the policy (one row per queue). */
    @PutMapping
    public RetryPolicyResponse upsert(@PathVariable UUID id,
                                      @Valid @RequestBody RetryPolicyRequest request,
                                      @RequestHeader(name = ACTOR_HEADER, defaultValue = DEFAULT_ACTOR)
                                      String actor) {
        return retryPolicyService.upsert(id, request, actor);
    }

    @DeleteMapping
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@PathVariable UUID id,
                       @RequestHeader(name = ACTOR_HEADER, defaultValue = DEFAULT_ACTOR)
                       String actor) {
        retryPolicyService.delete(id, actor);
    }
}
