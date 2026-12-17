package org.pipelineframework.connector.http;

import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

import org.pipelineframework.connector.ConnectorInboundEventDescriptor;
import org.pipelineframework.connector.ConnectorOperationTypeContract;
import org.pipelineframework.connector.ConnectorProviderId;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Immutable pin for one selected OpenAPI 3.1 webhook inbound event trigger. */
public record HttpInboundEventPin(
    String event,
    int majorVersion,
    String inputType,
    String webhookName,
    String method,
    String mediaType,
    HttpWireSchema payloadSchema,
    String payloadMappingKey,
    HttpSecurityConstraint security,
    Optional<String> idempotencyHeader,
    Optional<String> idempotencyPayloadPointer,
    int acknowledgementStatus,
    String sourceFingerprint,
    String eventFingerprint
) {
    public HttpInboundEventPin(
        String event,
        int majorVersion,
        String inputType,
        String webhookName,
        String method,
        String mediaType,
        HttpWireSchema payloadSchema,
        String payloadMappingKey,
        HttpSecurityConstraint security,
        Optional<String> idempotencyHeader,
        Optional<String> idempotencyPayloadPointer,
        int acknowledgementStatus,
        String sourceFingerprint
    ) {
        this(event, majorVersion, inputType, webhookName, method, mediaType, payloadSchema, payloadMappingKey,
            security, idempotencyHeader, idempotencyPayloadPointer, acknowledgementStatus, sourceFingerprint,
            fingerprint(
                ConnectorProviderId.of(event).value(),
                majorVersion,
                HttpParameterPin.requireText(inputType, "HTTP inbound event canonical input"),
                HttpParameterPin.requireText(webhookName, "HTTP inbound event webhook name"),
                HttpParameterPin.requireText(method, "HTTP inbound event method").toUpperCase(Locale.ROOT),
                HttpRequestBodyPin.mediaType(mediaType),
                Objects.requireNonNull(payloadSchema, "HTTP inbound event payload schema"),
                ConnectorProviderId.of(payloadMappingKey).value(),
                Objects.requireNonNull(security, "HTTP inbound event security constraint"),
                Objects.requireNonNull(idempotencyHeader, "HTTP inbound event idempotencyHeader")
                    .map(h -> HttpParameterPin.requireText(h, "HTTP inbound event idempotencyHeader")),
                Objects.requireNonNull(idempotencyPayloadPointer, "HTTP inbound event idempotencyPayloadPointer")
                    .map(HttpInboundEventPin::validatePointer),
                acknowledgementStatus,
                HttpParameterPin.requireText(sourceFingerprint, "HTTP inbound event source fingerprint")
                    .toLowerCase(Locale.ROOT)));
    }

    public HttpInboundEventPin {
        event = ConnectorProviderId.of(event).value();
        if (majorVersion < 1) throw new IllegalArgumentException("HTTP inbound event majorVersion must be positive");
        inputType = HttpParameterPin.requireText(inputType, "HTTP inbound event canonical input");
        webhookName = HttpParameterPin.requireText(webhookName, "HTTP inbound event webhook name");
        method = HttpParameterPin.requireText(method, "HTTP inbound event method").toUpperCase(Locale.ROOT);
        if (!"POST".equals(method)) throw new IllegalArgumentException("HTTP inbound webhooks require POST");
        mediaType = HttpRequestBodyPin.mediaType(mediaType);
        payloadSchema = Objects.requireNonNull(payloadSchema, "HTTP inbound event payload schema");
        payloadMappingKey = ConnectorProviderId.of(payloadMappingKey).value();
        security = Objects.requireNonNull(security, "HTTP inbound event security constraint");
        idempotencyHeader = Objects.requireNonNull(idempotencyHeader, "HTTP inbound event idempotencyHeader")
            .map(h -> HttpParameterPin.requireText(h, "HTTP inbound event idempotencyHeader"));
        idempotencyPayloadPointer = Objects.requireNonNull(idempotencyPayloadPointer,
            "HTTP inbound event idempotencyPayloadPointer")
            .map(HttpInboundEventPin::validatePointer);
        if (idempotencyHeader.isPresent() && idempotencyPayloadPointer.isPresent()) {
            throw new IllegalArgumentException(
                "HTTP inbound event cannot declare both idempotencyHeader and idempotencyPayloadPointer");
        }
        if (acknowledgementStatus < 200 || acknowledgementStatus >= 300) {
            throw new IllegalArgumentException("HTTP inbound event acknowledgement must be an exact 2xx status");
        }
        sourceFingerprint = HttpParameterPin.requireText(sourceFingerprint, "HTTP inbound event source fingerprint")
            .toLowerCase(Locale.ROOT);
        if (!sourceFingerprint.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("HTTP inbound event source fingerprint must be SHA-256 hex");
        }
        eventFingerprint = HttpParameterPin.requireText(eventFingerprint, "HTTP inbound event fingerprint")
            .toLowerCase(Locale.ROOT);
        if (!eventFingerprint.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("HTTP inbound event fingerprint must be SHA-256 hex");
        }
        String expected = fingerprint(event, majorVersion, inputType, webhookName, method, mediaType, payloadSchema,
            payloadMappingKey, security, idempotencyHeader, idempotencyPayloadPointer, acknowledgementStatus,
            sourceFingerprint);
        if (!expected.equals(eventFingerprint)) {
            throw new IllegalArgumentException("HTTP inbound event pin fingerprint mismatch for " + identity());
        }
    }

    public String identity() {
        return event + "@" + majorVersion;
    }

    public ConnectorInboundEventDescriptor descriptor() {
        return new ConnectorInboundEventDescriptor(
            event, majorVersion, new ConnectorOperationTypeContract(inputType, Optional.empty()));
    }

    public ObjectNode toJson() {
        ObjectNode node = fields(event, majorVersion, inputType, webhookName, method, mediaType, payloadSchema,
            payloadMappingKey, security, idempotencyHeader, idempotencyPayloadPointer, acknowledgementStatus,
            sourceFingerprint);
        node.put("eventFingerprint", eventFingerprint);
        return node;
    }

    private static String validatePointer(String raw) {
        String value = HttpParameterPin.requireText(raw, "HTTP inbound event idempotencyPayloadPointer");
        if (!value.startsWith("/") || value.length() < 2) {
            throw new IllegalArgumentException("HTTP inbound event idempotencyPayloadPointer must be a JSON Pointer: " + raw);
        }
        return value;
    }

    private static String fingerprint(
        String event, int majorVersion, String inputType, String webhookName, String method, String mediaType,
        HttpWireSchema payloadSchema, String payloadMappingKey, HttpSecurityConstraint security,
        Optional<String> idempotencyHeader, Optional<String> idempotencyPayloadPointer,
        int acknowledgementStatus, String sourceFingerprint
    ) {
        return HttpPinnedJson.sha256(HttpPinnedJson.canonicalize(fields(
            event, majorVersion, inputType, webhookName, method, mediaType, payloadSchema, payloadMappingKey,
            security, idempotencyHeader, idempotencyPayloadPointer, acknowledgementStatus, sourceFingerprint)));
    }

    private static ObjectNode fields(
        String event, int majorVersion, String inputType, String webhookName, String method, String mediaType,
        HttpWireSchema payloadSchema, String payloadMappingKey, HttpSecurityConstraint security,
        Optional<String> idempotencyHeader, Optional<String> idempotencyPayloadPointer,
        int acknowledgementStatus, String sourceFingerprint
    ) {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.put("event", event);
        node.put("majorVersion", majorVersion);
        node.put("input", inputType);
        node.put("webhookName", webhookName);
        node.put("method", method);
        node.put("mediaType", mediaType);
        node.set("payloadSchema", payloadSchema.node());
        node.put("payloadSchemaFingerprint", payloadSchema.sha256());
        node.put("payloadMapping", payloadMappingKey);
        node.set("security", security.toJson());
        idempotencyHeader.ifPresent(value -> node.put("idempotencyHeader", value));
        idempotencyPayloadPointer.ifPresent(value -> node.put("idempotencyPayloadPointer", value));
        node.put("acknowledgementStatus", acknowledgementStatus);
        node.put("sourceFingerprint", sourceFingerprint);
        return node;
    }
}
