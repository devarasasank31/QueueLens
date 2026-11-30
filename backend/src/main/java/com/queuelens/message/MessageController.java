package com.queuelens.message;

import com.queuelens.common.PageResponse;
import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.data.domain.Pageable;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Publishing endpoints, nested under their queue. Idempotency and capacity
 * rules are documented on {@link MessageService}.
 */
@RestController
@RequestMapping("/api/queues/{queueId}/messages")
public class MessageController {

    private final MessageService messageService;

    public MessageController(MessageService messageService) {
        this.messageService = messageService;
    }

    /** 201 for a new message, 200 when the idempotency key already existed. */
    @PostMapping
    public ResponseEntity<MessageResponse> publish(
            @PathVariable UUID queueId,
            @Valid @RequestBody MessagePublishRequest request,
            @RequestHeader(name = "X-Actor", defaultValue = "system") String actor) {
        MessagePublishResult result = messageService.publish(queueId, request, actor);
        return result.created()
                ? ResponseEntity.status(HttpStatus.CREATED).body(result.message())
                : ResponseEntity.ok(result.message());
    }

    /** Atomic batch publish; 201 when at least one message was created. */
    @PostMapping("/batch")
    public ResponseEntity<MessageBatchPublishResponse> publishBatch(
            @PathVariable UUID queueId,
            @Valid @RequestBody MessageBatchPublishRequest request,
            @RequestHeader(name = "X-Actor", defaultValue = "system") String actor) {
        MessageBatchPublishResponse result = messageService.publishBatch(queueId, request, actor);
        return result.created() > 0
                ? ResponseEntity.status(HttpStatus.CREATED).body(result)
                : ResponseEntity.ok(result);
    }

    /** Newest-first message listing with state filter and free-text search. */
    @GetMapping
    public PageResponse<MessageResponse> list(
            @PathVariable UUID queueId,
            @RequestParam(required = false) String state,
            @RequestParam(required = false) String search,
            Pageable pageable) {
        return messageService.listMessages(queueId, state, search, pageable);
    }

    @GetMapping("/{messageId}")
    public MessageResponse get(@PathVariable UUID queueId, @PathVariable UUID messageId) {
        return messageService.getMessage(queueId, messageId);
    }

    /**
     * Purges the backlog (pending, non in-flight messages). Finished and
     * in-flight rows are kept; returns how many rows were removed.
     */
    @DeleteMapping
    public MessagePurgeResponse purge(
            @PathVariable UUID queueId,
            @RequestHeader(name = "X-Actor", defaultValue = "system") String actor) {
        return messageService.purgeMessages(queueId, actor);
    }
}
