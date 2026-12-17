package org.pipelineframework.connector.asyncapi;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

import org.pipelineframework.connector.ConnectionRef;

/** Application binding configuration for provider asyncapi.client version 1. */
public record AsyncApiProviderConfiguration(
    ConnectionRef connection,
    Optional<Integer> maxMessageBytes,
    Optional<Duration> sendTimeout
) {
    public static final int DEFAULT_MAX_MESSAGE_BYTES = 262_144;
    public static final int ABSOLUTE_MAX_MESSAGE_BYTES = 4 * 1024 * 1024;
    public static final Duration DEFAULT_SEND_TIMEOUT = Duration.ofSeconds(10);

    public AsyncApiProviderConfiguration {
        connection = Objects.requireNonNull(connection, "AsyncAPI connection reference must not be null");
        maxMessageBytes = Objects.requireNonNull(maxMessageBytes, "maxMessageBytes must not be null");
        sendTimeout = Objects.requireNonNull(sendTimeout, "sendTimeout must not be null");
        maxMessageBytes.ifPresent(limit -> {
            if (limit < 1 || limit > ABSOLUTE_MAX_MESSAGE_BYTES) {
                throw new IllegalArgumentException(
                    "maxMessageBytes must be between 1 and " + ABSOLUTE_MAX_MESSAGE_BYTES);
            }
        });
        sendTimeout.ifPresent(timeout -> {
            if (timeout.isZero() || timeout.isNegative()) {
                throw new IllegalArgumentException("sendTimeout must be positive");
            }
        });
    }

    public int effectiveMaxMessageBytes() {
        return maxMessageBytes.orElse(DEFAULT_MAX_MESSAGE_BYTES);
    }

    public Duration effectiveSendTimeout() {
        return sendTimeout.orElse(DEFAULT_SEND_TIMEOUT);
    }
}
