package org.pipelineframework.connector.stripe;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Per-operation configuration schema for Stripe Command and Query steps.
 * All fields are optional so steps with empty {@code {}} configuration bind cleanly.
 */
public record StripeOperationConfiguration(Optional<Integer> requestTimeoutSeconds) {
    public static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(15);

    public StripeOperationConfiguration {
        requestTimeoutSeconds = Objects.requireNonNull(
            requestTimeoutSeconds, "requestTimeoutSeconds must not be null");
        requestTimeoutSeconds.ifPresent(seconds -> {
            if (seconds < 1 || seconds > 120) {
                throw new IllegalArgumentException("requestTimeoutSeconds must be between 1 and 120");
            }
        });
    }

    public StripeOperationConfiguration() {
        this(Optional.empty());
    }

    Duration effectiveTimeout(Duration providerDefault) {
        return requestTimeoutSeconds.map(Duration::ofSeconds).orElse(providerDefault);
    }
}
