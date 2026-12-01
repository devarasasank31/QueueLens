package com.queuelens.consumer;

import java.util.UUID;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Consumer lifecycle API: inspect, start, and stop the consumer attached to a
 * queue.
 *
 * <p>Start is refused with 409 while the queue is not {@code ACTIVE}; start
 * and stop are idempotent. Every accepted mutation is audited with the
 * optional {@code X-Actor} header (default {@code system}).</p>
 */
@RestController
@RequestMapping("/api/queues/{id}/consumer")
public class ConsumerController {

    static final String ACTOR_HEADER = "X-Actor";
    static final String DEFAULT_ACTOR = "system";

    private final ConsumerService consumerService;

    public ConsumerController(ConsumerService consumerService) {
        this.consumerService = consumerService;
    }

    /** Current consumer status; queues that never started one report {@code running=false}. */
    @GetMapping
    public ConsumerResponse status(@PathVariable UUID id) {
        return consumerService.status(id);
    }

    @PostMapping("/start")
    public ConsumerResponse start(@PathVariable UUID id,
                                  @RequestHeader(name = ACTOR_HEADER, defaultValue = DEFAULT_ACTOR)
                                  String actor) {
        return consumerService.start(id, actor);
    }

    @PostMapping("/stop")
    public ConsumerResponse stop(@PathVariable UUID id,
                                 @RequestHeader(name = ACTOR_HEADER, defaultValue = DEFAULT_ACTOR)
                                 String actor) {
        return consumerService.stop(id, actor);
    }
}
