package org.pipelineframework.connector.asyncapi;

import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/** Supported normalized AsyncAPI transport protocol identifiers. */
public final class AsyncApiProtocol {
    public static final String HTTP = "http";
    public static final String EVENTBRIDGE = "eventbridge";
    public static final String SQS = "sqs";
    public static final String SQS_FIFO = "sqs-fifo";
    public static final String SNS = "sns";
    public static final String SNS_FIFO = "sns-fifo";
    public static final String KAFKA = "kafka";

    public static final Set<String> SUPPORTED = Set.of(
        HTTP, EVENTBRIDGE, SQS, SQS_FIFO, SNS, SNS_FIFO, KAFKA);

    private AsyncApiProtocol() {
    }

    public static String normalize(String value) {
        String normalized = Objects.requireNonNull(value, "AsyncAPI protocol must not be null")
            .trim().toLowerCase(Locale.ROOT);
        if (!SUPPORTED.contains(normalized)) {
            throw new IllegalArgumentException("unsupported AsyncAPI protocol: " + value);
        }
        return normalized;
    }

    public static boolean supportsBrokerDeduplication(String protocol) {
        String normalized = normalize(protocol);
        return SQS_FIFO.equals(normalized) || SNS_FIFO.equals(normalized);
    }

    public static boolean isFifo(String protocol) {
        return supportsBrokerDeduplication(protocol);
    }
}
