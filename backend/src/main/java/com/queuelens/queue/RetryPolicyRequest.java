package com.queuelens.queue;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

/**
 * Full replacement payload for a queue's retry policy (PUT semantics:
 * every field is required, partial updates are not offered so a policy is
 * always internally consistent). Bounds mirror the {@code retry_policy}
 * check constraints in V1; the {@code maxBackoffMs >= initialBackoffMs}
 * cross-field rule is enforced in {@link RetryPolicyService} because bean
 * validation cannot express it.
 *
 * <p>{@code maxAttempts} caps the <i>total</i> processing attempts of a
 * message including its first delivery: a failure at attempt {@code N} with
 * {@code N >= maxAttempts} exhausts the policy and dead-letters the message
 * (0 and 1 therefore both mean "no retries").</p>
 */
public record RetryPolicyRequest(
        @Min(0)
        @Max(20)
        int maxAttempts,

        @NotNull
        BackoffStrategy backoffStrategy,

        @Min(1)
        long initialBackoffMs,

        @Min(1)
        long maxBackoffMs,

        @NotNull
        @DecimalMin(value = "1.0", inclusive = true)
        double multiplier
) {
}
