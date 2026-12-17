package org.pipelineframework.connector.asyncapi;

import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

import org.pipelineframework.connector.ConnectorInboundEventDescriptor;
import org.pipelineframework.connector.ConnectorOperationTypeContract;
import org.pipelineframework.connector.ConnectorProviderId;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Immutable pin for one selected AsyncAPI 3.0 {@code action: receive} inbound event trigger. */
public record AsyncApiInboundEventPin(
    String event,
    int majorVersion,
    String inputType,
    String channel,
    String message,
    String protocol,
    String contentType,
    AsyncApiCloudEventsPin.Mode cloudEventsMode,
    AsyncApiWireSchema payloadSchema,
    String payloadMappingKey,
    AsyncApiSecurityConstraint security,
    Optional<AsyncApiIdempotencyKeyPin> idempotencyKey,
    int acknowledgementStatus,
    String sourceFingerprint,
    String eventFingerprint
) {
    public AsyncApiInboundEventPin(
        String event,
        int majorVersion,
        String inputType,
        String channel,
        String message,
        String protocol,
        String contentType,
        AsyncApiCloudEventsPin.Mode cloudEventsMode,
        AsyncApiWireSchema payloadSchema,
        String payloadMappingKey,
        AsyncApiSecurityConstraint security,
        Optional<AsyncApiIdempotencyKeyPin> idempotencyKey,
        int acknowledgementStatus,
        String sourceFingerprint
    ) {
        this(event, majorVersion, inputType, channel, message, protocol, contentType, cloudEventsMode,
            payloadSchema, payloadMappingKey, security, idempotencyKey, acknowledgementStatus, sourceFingerprint,
            fingerprint(
                ConnectorProviderId.of(event).value(),
                majorVersion,
                requireText(inputType, "inbound event input type"),
                requireText(channel, "inbound event channel"),
                requireText(message, "inbound event message"),
                AsyncApiProtocol.normalize(protocol),
                AsyncApiReplyPin.normalizeContentType(contentType),
                Objects.requireNonNull(cloudEventsMode, "cloudEventsMode must not be null"),
                Objects.requireNonNull(payloadSchema, "payloadSchema must not be null"),
                ConnectorProviderId.of(payloadMappingKey).value(),
                Objects.requireNonNull(security, "security must not be null"),
                Objects.requireNonNull(idempotencyKey, "idempotencyKey must not be null"),
                acknowledgementStatus,
                digest(sourceFingerprint, "sourceFingerprint")));
    }

    public AsyncApiInboundEventPin {
        event = ConnectorProviderId.of(event).value();
        if (majorVersion < 1) throw new IllegalArgumentException("AsyncAPI inbound event version must be positive");
        inputType = requireText(inputType, "inbound event input type");
        channel = requireText(channel, "inbound event channel");
        message = requireText(message, "inbound event message");
        protocol = AsyncApiProtocol.normalize(protocol);
        contentType = AsyncApiReplyPin.normalizeContentType(contentType);
        cloudEventsMode = Objects.requireNonNull(cloudEventsMode, "cloudEventsMode must not be null");
        payloadSchema = Objects.requireNonNull(payloadSchema, "payloadSchema must not be null");
        payloadMappingKey = ConnectorProviderId.of(payloadMappingKey).value();
        security = Objects.requireNonNull(security, "security must not be null");
        idempotencyKey = Objects.requireNonNull(idempotencyKey, "idempotencyKey must not be null");
        if (acknowledgementStatus < 200 || acknowledgementStatus >= 300) {
            throw new IllegalArgumentException("inbound event acknowledgementStatus must be 2xx: " + acknowledgementStatus);
        }
        sourceFingerprint = digest(sourceFingerprint, "sourceFingerprint");
        eventFingerprint = digest(eventFingerprint, "eventFingerprint");
        String expected = fingerprint(event, majorVersion, inputType, channel, message, protocol, contentType,
            cloudEventsMode, payloadSchema, payloadMappingKey, security, idempotencyKey, acknowledgementStatus,
            sourceFingerprint);
        if (!expected.equals(eventFingerprint)) {
            throw new IllegalArgumentException("AsyncAPI inbound event pin fingerprint mismatch for " + identity());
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
        ObjectNode node = fields(event, majorVersion, inputType, channel, message, protocol, contentType,
            cloudEventsMode, payloadSchema, payloadMappingKey, security, idempotencyKey, acknowledgementStatus,
            sourceFingerprint);
        node.put("eventFingerprint", eventFingerprint);
        return node;
    }

    public static AsyncApiInboundEventPin fromJson(JsonNode node) {
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("AsyncAPI inbound event pin must be an object");
        }
        Optional<AsyncApiIdempotencyKeyPin> idem = node.has("idempotencyKey")
            ? Optional.of(AsyncApiIdempotencyKeyPin.fromJson(node.path("idempotencyKey")))
            : Optional.empty();
        return new AsyncApiInboundEventPin(
            node.path("event").asString(""),
            node.path("majorVersion").asInt(0),
            node.path("input").asString(""),
            node.path("channel").asString(""),
            node.path("message").asString(""),
            node.path("protocol").asString(""),
            node.path("contentType").asString(""),
            AsyncApiCloudEventsPin.Mode.valueOf(node.path("cloudEventsMode").asString("NONE")),
            new AsyncApiWireSchema(
                AsyncApiPinnedJson.canonicalize(node.path("payloadSchema")),
                node.path("payloadSchemaFingerprint").asString("")),
            node.path("payloadMapping").asString(""),
            AsyncApiSecurityConstraint.fromJson(node.path("security")),
            idem,
            node.path("acknowledgementStatus").asInt(202),
            node.path("sourceFingerprint").asString(""),
            node.path("eventFingerprint").asString(""));
    }

    private static String fingerprint(
        String event, int majorVersion, String inputType, String channel, String message, String protocol,
        String contentType, AsyncApiCloudEventsPin.Mode cloudEventsMode, AsyncApiWireSchema payloadSchema,
        String payloadMappingKey, AsyncApiSecurityConstraint security, Optional<AsyncApiIdempotencyKeyPin> idempotencyKey,
        int acknowledgementStatus, String sourceFingerprint
    ) {
        return AsyncApiPinnedJson.sha256(AsyncApiPinnedJson.canonicalize(fields(
            event, majorVersion, inputType, channel, message, protocol, contentType, cloudEventsMode,
            payloadSchema, payloadMappingKey, security, idempotencyKey, acknowledgementStatus, sourceFingerprint)));
    }

    private static ObjectNode fields(
        String event, int majorVersion, String inputType, String channel, String message, String protocol,
        String contentType, AsyncApiCloudEventsPin.Mode cloudEventsMode, AsyncApiWireSchema payloadSchema,
        String payloadMappingKey, AsyncApiSecurityConstraint security, Optional<AsyncApiIdempotencyKeyPin> idempotencyKey,
        int acknowledgementStatus, String sourceFingerprint
    ) {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.put("event", event);
        node.put("majorVersion", majorVersion);
        node.put("input", inputType);
        node.put("channel", channel);
        node.put("message", message);
        node.put("protocol", protocol);
        node.put("contentType", contentType);
        node.put("cloudEventsMode", cloudEventsMode.name());
        node.set("payloadSchema", payloadSchema.node());
        node.put("payloadSchemaFingerprint", payloadSchema.sha256());
        node.put("payloadMapping", payloadMappingKey);
        node.set("security", security.toJson());
        idempotencyKey.ifPresent(value -> node.set("idempotencyKey", value.toJson()));
        node.put("acknowledgementStatus", acknowledgementStatus);
        node.put("sourceFingerprint", sourceFingerprint);
        return node;
    }

    private static String digest(String value, String label) {
        String text = requireText(value, label).toLowerCase(Locale.ROOT);
        if (!text.matches("[0-9a-f]{64}")) throw new IllegalArgumentException(label + " must be SHA-256 hex");
        return text;
    }

    private static String requireText(String value, String label) {
        String text = Objects.requireNonNull(value, label + " must not be null").trim();
        if (text.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return text;
    }
}
