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
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST API for queue configurations: create, read, update, list, and delete.
 */
@RestController
@RequestMapping("/api/queues")
public class QueueController {

    private final QueueService queueService;

    public QueueController(QueueService queueService) {
        this.queueService = queueService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public QueueResponse create(@Valid @RequestBody QueueCreateRequest request) {
        return queueService.create(request);
    }

    @GetMapping("/{id}")
    public QueueResponse get(@PathVariable UUID id) {
        return queueService.get(id);
    }

    @GetMapping
    public PageResponse<QueueResponse> list(
            @RequestParam(required = false) String search,
            @RequestParam(required = false) String status,
            Pageable pageable) {
        return queueService.list(search, status, pageable);
    }

    @PutMapping("/{id}")
    public QueueResponse update(@PathVariable UUID id, @Valid @RequestBody QueueUpdateRequest request) {
        return queueService.update(id, request);
    }

    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@PathVariable UUID id) {
        queueService.delete(id);
    }
}
