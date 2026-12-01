package com.queuelens.deadletter;

import java.util.UUID;

import org.springframework.data.domain.Pageable;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.queuelens.common.PageResponse;

/**
 * Dead-letter API for one queue: browse the failure history, replay a
 * parked payload back to the work queue, or dismiss it. Rules and state
 * guards are documented on {@link DeadLetterService}; every mutation
 * accepts the optional {@code X-Actor} header (default {@code system})
 * recorded in the audit trail.
 */
@RestController
@RequestMapping("/api/queues/{id}/dead-letters")
public class DeadLetterController {

    static final String ACTOR_HEADER = "X-Actor";
    static final String DEFAULT_ACTOR = "system";

    private final DeadLetterService deadLetterService;

    public DeadLetterController(DeadLetterService deadLetterService) {
        this.deadLetterService = deadLetterService;
    }

    /** Newest-failed-first history with an optional state filter. */
    @GetMapping
    public PageResponse<DeadLetterResponse> list(
            @PathVariable UUID id,
            @RequestParam(required = false) String state,
            Pageable pageable) {
        return deadLetterService.list(id, state, pageable);
    }

    /** Re-publishes a PARKED record to an ACTIVE queue (409 otherwise). */
    @PostMapping("/{deadLetterId}/replay")
    public DeadLetterResponse replay(@PathVariable UUID id,
                                     @PathVariable UUID deadLetterId,
                                     @RequestHeader(name = ACTOR_HEADER,
                                             defaultValue = DEFAULT_ACTOR) String actor) {
        return deadLetterService.replay(id, deadLetterId, actor);
    }

    /** Marks a PARKED record DISMISSED (409 otherwise). */
    @PostMapping("/{deadLetterId}/dismiss")
    public DeadLetterResponse dismiss(@PathVariable UUID id,
                                      @PathVariable UUID deadLetterId,
                                      @RequestHeader(name = ACTOR_HEADER,
                                              defaultValue = DEFAULT_ACTOR) String actor) {
        return deadLetterService.dismiss(id, deadLetterId, actor);
    }
}
