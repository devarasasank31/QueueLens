package com.queuelens.message;

import jakarta.validation.Valid;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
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
}
