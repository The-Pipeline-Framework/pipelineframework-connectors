package org.pipelineframework.connector.asyncapi.aws;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.pipelineframework.connector.asyncapi.AsyncApiReplyAdmissionService;
import org.pipelineframework.connector.asyncapi.AsyncApiReplyDisposition;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;

/**
 * AWS SQS adapter for correlated AsyncAPI 3.0 reply queues.
 *
 * <p>Extracts SQS string {@code MessageAttributes} (and optional system attributes) and delegates correlation,
 * authentication ({@code method="MESSAGE"}, {@code BROKER_ATTRIBUTE} target), pinned schema validation,
 * canonical mapping, and Await completion to {@link AsyncApiReplyAdmissionService}.</p>
 */
@ApplicationScoped
public final class AwsSqsAsyncApiReplyAdapter {
    private static final String BROKER_ATTRIBUTE = "BROKER_ATTRIBUTE";

    @Inject AsyncApiReplyAdmissionService admissionService;

    public AwsSqsAsyncApiReplyAdapter() {
    }

    public AwsSqsAsyncApiReplyAdapter(AsyncApiReplyAdmissionService admissionService) {
        this.admissionService = Objects.requireNonNull(admissionService, "admissionService");
    }

    /** Admits one AWS SDK v2 SQS reply message into Await for a pinned AsyncAPI operation. */
    public Uni<AsyncApiReplyDisposition> handleMessage(
        String operationId,
        int operationMajorVersion,
        Message message
    ) {
        return handleMessage(operationId, operationMajorVersion, message,
            Thread.currentThread().getContextClassLoader());
    }

    /** Admits one AWS SDK v2 SQS reply message using an explicit ClassLoader for pin resolution. */
    public Uni<AsyncApiReplyDisposition> handleMessage(
        String operationId,
        int operationMajorVersion,
        Message message,
        ClassLoader loader
    ) {
        Objects.requireNonNull(message, "SQS message must not be null");
        String body = message.body() == null ? "" : message.body();
        Map<String, String> headers = new LinkedHashMap<>();
        if (message.hasMessageAttributes()) {
            for (Map.Entry<String, MessageAttributeValue> entry : message.messageAttributes().entrySet()) {
                MessageAttributeValue value = entry.getValue();
                if (value != null && value.stringValue() != null) {
                    headers.put(entry.getKey(), value.stringValue());
                }
            }
        }
        if (message.hasAttributes()) {
            message.attributesAsStrings().forEach((name, value) -> {
                if (value != null && !headers.containsKey(name)) {
                    headers.put(name, value);
                }
            });
        }
        return admissionService.admitBrokerReply(
            operationId, operationMajorVersion, body, headers, BROKER_ATTRIBUTE, loader);
    }

    /** Admits raw SQS Lambda Event Source Mapping record fields (body + flat string attributes) without SDK wrapper. */
    public Uni<AsyncApiReplyDisposition> handleRawRecord(
        String operationId,
        int operationMajorVersion,
        String body,
        Map<String, String> attributes,
        ClassLoader loader
    ) {
        Objects.requireNonNull(body, "SQS record body must not be null");
        Objects.requireNonNull(attributes, "SQS record attributes must not be null");
        return admissionService.admitBrokerReply(
            operationId, operationMajorVersion, body, attributes, BROKER_ATTRIBUTE, loader);
    }
}
