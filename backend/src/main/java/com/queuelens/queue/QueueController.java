package com.queuelens.queue;

import com.queuelens.common.PageResponse;
import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.data.domain.Pageable;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST API for queue configurations: create, read, update, list, delete, and
 * lifecycle transitions (pause/resume/retire/restore).
 *
 * <p>Every mutation accepts an optional {@code X-Actor} header that is recorded
 * in the audit trail; it defaults to {@code system} for unattributed calls.</p>
 */
@RestController
@RequestMapping("/api/queues")
public class QueueController {

    static final String ACTOR_HEADER = "X-Actor";
    static final String DEFAULT_ACTOR = "system";

    private final QueueService queueService;

    public QueueController(QueueService queueService) {
        this.queueService = queueService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public QueueResponse create(@Valid @RequestBody QueueCreateRequest request,
                                @RequestHeader(name = ACTOR_HEADER, defaultValue = DEFAULT_ACTOR)
                                String actor) {
        return queueService.create(request, actor);
    }

    @GetMapping("/{id}")
    public QueueResponse get(@PathVariable UUID id) {
        return queueService.get(id);
    }

    /** Live statistics for the dashboard: depth, states, consumers, DLQ. */
    @GetMapping("/{id}/stats")
    public QueueStatsResponse stats(@PathVariable UUID id) {
        return queueService.getStats(id);
    }

    @GetMapping
    public PageResponse<QueueResponse> list(
            @RequestParam(required = false) String search,
            @RequestParam(required = false) String status,
            Pageable pageable) {
        return queueService.list(search, status, pageable);
    }

    @PutMapping("/{id}")
    public QueueResponse update(@PathVariable UUID id,
                                @Valid @RequestBody QueueUpdateRequest request,
                                @RequestHeader(name = ACTOR_HEADER, defaultValue = DEFAULT_ACTOR)
                                String actor) {
        return queueService.update(id, request, actor);
    }

    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@PathVariable UUID id,
                       @RequestHeader(name = ACTOR_HEADER, defaultValue = DEFAULT_ACTOR)
                       String actor) {
        queueService.delete(id, actor);
    }

    @PostMapping("/{id}/pause")
    public QueueResponse pause(@PathVariable UUID id,
                               @RequestHeader(name = ACTOR_HEADER, defaultValue = DEFAULT_ACTOR)
                               String actor) {
        return queueService.pause(id, actor);
    }

    @PostMapping("/{id}/resume")
    public QueueResponse resume(@PathVariable UUID id,
                                @RequestHeader(name = ACTOR_HEADER, defaultValue = DEFAULT_ACTOR)
                                String actor) {
        return queueService.resume(id, actor);
    }

    /** Soft delete for queues that still hold messages. */
    @PostMapping("/{id}/retire")
    public QueueResponse retire(@PathVariable UUID id,
                                @RequestHeader(name = ACTOR_HEADER, defaultValue = DEFAULT_ACTOR)
                                String actor) {
        return queueService.retire(id, actor);
    }

    @PostMapping("/{id}/restore")
    public QueueResponse restore(@PathVariable UUID id,
                                 @RequestHeader(name = ACTOR_HEADER, defaultValue = DEFAULT_ACTOR)
                                 String actor) {
        return queueService.restore(id, actor);
    }
}
