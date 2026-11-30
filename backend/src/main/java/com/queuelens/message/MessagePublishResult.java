package com.queuelens.message;

/**
 * Internal result of a single publish: the stored message plus whether this
 * call created it ({@code true}, HTTP 201) or replayed an existing one
 * ({@code false}, HTTP 200).
 */
public record MessagePublishResult(MessageResponse message, boolean created) {
}
