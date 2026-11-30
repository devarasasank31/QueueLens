package com.queuelens.message;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;

/**
 * Payload for publishing up to {@link #MAX_BATCH_SIZE} messages in one
 * atomic request: either every new message is stored or none is.
 */
public record MessageBatchPublishRequest(
        @NotEmpty
        @Size(max = MAX_BATCH_SIZE)
        List<@NotNull @Valid MessagePublishRequest> messages
) {
    public static final int MAX_BATCH_SIZE = 1_000;
}
