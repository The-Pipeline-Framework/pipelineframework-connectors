package org.pipelineframework.connector.asyncapi.aws;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.pipelineframework.connector.InboundEventDisposition;
import org.pipelineframework.event.InboundEventAdmissionResult;
import org.pipelineframework.event.InboundEventAdmissionService;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;

/**
 * AWS SQS adapter for independent AsyncAPI 3.0 {@code action: receive} inbound event triggers ({@code input.event}).
 *
 * <p>Extracts SQS string {@code MessageAttributes}, system attributes (including {@code MessageDeduplicationId}),
 * and {@code MessageId} and delegates authentication ({@code method="MESSAGE"}), pinned schema validation,
 * canonical mapping, mandatory idempotency key extraction, and execution admission to
 * {@link InboundEventAdmissionService}.</p>
 */
@ApplicationScoped
public final class AwsSqsInboundEventAdapter {
    private static final String DEFAULT_CONTENT_TYPE = "application/json";

    @Inject InboundEventAdmissionService admissionService;

    public AwsSqsInboundEventAdapter() {
    }

    public AwsSqsInboundEventAdapter(InboundEventAdmissionService admissionService) {
        this.admissionService = Objects.requireNonNull(admissionService, "admissionService");
    }

    /** Admits one AWS SDK v2 SQS message for a pinned inbound event trigger. */
    public Uni<AwsSqsInboundDisposition> handleMessage(String bindingName, String eventId, Message message) {
        return handleMessage(bindingName, eventId, message, Thread.currentThread().getContextClassLoader());
    }

    /** Admits one AWS SDK v2 SQS message using an explicit ClassLoader for pin resolution. */
    public Uni<AwsSqsInboundDisposition> handleMessage(
        String bindingName,
        String eventId,
        Message message,
        ClassLoader loader
    ) {
        Objects.requireNonNull(message, "SQS message must not be null");
        String body = message.body() == null ? "" : message.body();
        Map<String, String> attributes = new LinkedHashMap<>();
        if (message.hasMessageAttributes()) {
            for (Map.Entry<String, MessageAttributeValue> entry : message.messageAttributes().entrySet()) {
                String key = entry.getKey();
                if (key == null || isReservedBrokerIdentityAttribute(key)) {
                    continue;
                }
                MessageAttributeValue value = entry.getValue();
                if (value != null && value.stringValue() != null) {
                    attributes.put(key, value.stringValue());
                }
            }
        }
        if (message.hasAttributes()) {
            message.attributesAsStrings().forEach((name, value) -> {
                if (name != null && value != null
                    && (isReservedBrokerIdentityAttribute(name) || !containsIgnoreCase(attributes, name))) {
                    attributes.put(name, value);
                }
            });
        }
        if (message.messageId() != null && !message.messageId().isBlank()) {
            attributes.put("MessageId", message.messageId());
        }
        return handleRawRecord(bindingName, eventId, body, attributes, loader);
    }

    private static boolean isReservedBrokerIdentityAttribute(String name) {
        String lower = name.toLowerCase(Locale.ROOT);
        return "messageid".equals(lower) || "messagededuplicationid".equals(lower);
    }

    private static boolean containsIgnoreCase(Map<String, String> map, String name) {
        String lower = name.toLowerCase(Locale.ROOT);
        return map.keySet().stream().anyMatch(existing -> existing.toLowerCase(Locale.ROOT).equals(lower));
    }

    /** Admits raw SQS Lambda Event Source Mapping record fields (body + flat string attributes). */
    public Uni<AwsSqsInboundDisposition> handleRawRecord(
        String bindingName,
        String eventId,
        String body,
        Map<String, String> attributes,
        ClassLoader loader
    ) {
        Objects.requireNonNull(bindingName, "bindingName must not be null");
        Objects.requireNonNull(eventId, "eventId must not be null");
        Objects.requireNonNull(body, "SQS record body must not be null");
        Objects.requireNonNull(attributes, "SQS record attributes must not be null");
        Objects.requireNonNull(loader, "loader must not be null");

        Map<String, List<String>> headers = new LinkedHashMap<>();
        String contentType = DEFAULT_CONTENT_TYPE;
        for (Map.Entry<String, String> entry : attributes.entrySet()) {
            if (entry.getKey() == null || entry.getValue() == null) {
                continue;
            }
            headers.put(entry.getKey(), List.of(entry.getValue()));
            if ("content-type".equalsIgnoreCase(entry.getKey())) {
                String normalized = entry.getValue().trim().toLowerCase(Locale.ROOT);
                int semi = normalized.indexOf(';');
                String essence = semi >= 0 ? normalized.substring(0, semi).trim() : normalized;
                if (!essence.isEmpty()) {
                    contentType = essence;
                }
            }
        }
        return admissionService.admit(
                bindingName,
                eventId,
                "MESSAGE",
                contentType,
                headers,
                body.getBytes(StandardCharsets.UTF_8),
                loader)
            .map(AwsSqsInboundEventAdapter::toDisposition);
    }

    private static AwsSqsInboundDisposition toDisposition(InboundEventAdmissionResult result) {
        InboundEventDisposition disposition = result.disposition();
        return switch (disposition) {
            case ACCEPTED, DUPLICATE -> AwsSqsInboundDisposition.ACKNOWLEDGE;
            case REJECTED_UNAUTHENTICATED, REJECTED_INVALID -> AwsSqsInboundDisposition.REJECT;
            case TEMPORARILY_UNAVAILABLE -> AwsSqsInboundDisposition.RETRY;
        };
    }
}
