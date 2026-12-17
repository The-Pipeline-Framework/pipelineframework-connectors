package org.pipelineframework.connector.asyncapi;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import org.pipelineframework.connector.ConnectorExecutionContext;

/** Framed, validated outbound message ready for a pluggable AsyncApiTransportProvider. */
public record AsyncApiPublishRequest<C extends AsyncApiConnection>(
    C connection,
    AsyncApiOperationPin pin,
    byte[] payloadBytes,
    String contentType,
    Map<String, String> headers,
    Optional<String> partitionOrGroupKey,
    Optional<String> brokerDeduplicationId,
    Duration sendTimeout,
    int maxResponseBytes,
    ConnectorExecutionContext executionContext
) {
    public AsyncApiPublishRequest {
        connection = Objects.requireNonNull(connection, "AsyncAPI connection must not be null");
        pin = Objects.requireNonNull(pin, "AsyncAPI operation pin must not be null");
        payloadBytes = Objects.requireNonNull(payloadBytes, "payloadBytes must not be null").clone();
        contentType = Objects.requireNonNull(contentType, "contentType must not be null").trim();
        if (contentType.isEmpty()) throw new IllegalArgumentException("contentType must not be blank");
        headers = Map.copyOf(Objects.requireNonNull(headers, "headers must not be null"));
        partitionOrGroupKey = Objects.requireNonNull(partitionOrGroupKey, "partitionOrGroupKey must not be null");
        brokerDeduplicationId = Objects.requireNonNull(brokerDeduplicationId, "brokerDeduplicationId must not be null");
        sendTimeout = Objects.requireNonNull(sendTimeout, "sendTimeout must not be null");
        if (sendTimeout.isZero() || sendTimeout.isNegative()) {
            throw new IllegalArgumentException("sendTimeout must be positive");
        }
        if (maxResponseBytes < 1) {
            throw new IllegalArgumentException("maxResponseBytes must be positive");
        }
        executionContext = Objects.requireNonNull(executionContext, "executionContext must not be null");
    }

    @Override
    public byte[] payloadBytes() {
        return payloadBytes.clone();
    }
}
