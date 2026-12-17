package org.pipelineframework.connector.asyncapi;

import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

import org.pipelineframework.connector.ConnectorOperationCallbackDescriptor;
import org.pipelineframework.connector.ConnectorOperationTypeContract;
import org.pipelineframework.connector.ConnectorProviderId;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Immutable correlated AsyncAPI 3.0 reply completion contract attached to one initiating send Command. */
public record AsyncApiReplyPin(
    String id,
    String operation,
    int majorVersion,
    String correlationIdLocation,
    Optional<String> addressLocation,
    CorrelationCarrier correlationCarrier,
    String contentType,
    AsyncApiWireSchema payloadSchema,
    String payloadMappingKey,
    String inputType,
    AsyncApiSecurityConstraint security,
    Optional<Integer> acknowledgementStatus,
    boolean required,
    String sourceFingerprint
) {
    public enum CorrelationCarrier {
        SIGNED_RESUME_TOKEN,
        CORRELATION_ID
    }

    public AsyncApiReplyPin {
        id = ConnectorProviderId.of(id).value();
        operation = ConnectorProviderId.of(operation).value();
        if (majorVersion < 1) throw new IllegalArgumentException("AsyncAPI reply Command version must be positive");
        correlationIdLocation = validateRuntimeExpression(correlationIdLocation, "correlationIdLocation");
        addressLocation = Objects.requireNonNull(addressLocation, "reply addressLocation must not be null")
            .map(value -> validateRuntimeExpression(value, "addressLocation"));
        correlationCarrier = Objects.requireNonNull(correlationCarrier, "correlationCarrier must not be null");
        contentType = normalizeContentType(contentType);
        payloadSchema = Objects.requireNonNull(payloadSchema, "reply payloadSchema must not be null");
        payloadMappingKey = ConnectorProviderId.of(payloadMappingKey).value();
        inputType = requireText(inputType, "reply canonical input type");
        security = Objects.requireNonNull(security, "reply security constraint must not be null");
        acknowledgementStatus = Objects.requireNonNull(acknowledgementStatus, "reply acknowledgementStatus must not be null");
        acknowledgementStatus.ifPresent(status -> {
            if (status < 200 || status >= 300) {
                throw new IllegalArgumentException("reply acknowledgementStatus must be an exact 2xx status");
            }
        });
        sourceFingerprint = requireText(sourceFingerprint, "reply sourceFingerprint").toLowerCase(Locale.ROOT);
        if (!sourceFingerprint.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("reply sourceFingerprint must be SHA-256 hex");
        }
    }

    public ConnectorOperationCallbackDescriptor descriptor() {
        return new ConnectorOperationCallbackDescriptor(id,
            new ConnectorOperationTypeContract(inputType, Optional.empty()), required);
    }

    public Optional<String> payloadCorrelationPointer() {
        return payloadPointer(correlationIdLocation);
    }

    public Optional<String> headerCorrelationPointer() {
        return headerPointer(correlationIdLocation);
    }

    public Optional<String> headerCorrelationName() {
        return headerCorrelationPointer().map(AsyncApiReplyPin::decodeHeaderPointerName);
    }

    public Optional<String> payloadAddressPointer() {
        return addressLocation.flatMap(AsyncApiReplyPin::payloadPointer);
    }

    public Optional<String> headerAddressPointer() {
        return addressLocation.flatMap(AsyncApiReplyPin::headerPointer);
    }

    public Optional<String> headerAddressName() {
        return headerAddressPointer().map(AsyncApiReplyPin::decodeHeaderPointerName);
    }

    public static Optional<String> payloadPointer(String expression) {
        return expression.startsWith("$message.payload#")
            ? Optional.of(expression.substring("$message.payload#".length())) : Optional.empty();
    }

    public static Optional<String> headerPointer(String expression) {
        return expression.startsWith("$message.header#")
            ? Optional.of(expression.substring("$message.header#".length())) : Optional.empty();
    }

    public static String decodeHeaderPointerName(String pointer) {
        String raw = Objects.requireNonNull(pointer, "header pointer must not be null");
        if (!raw.startsWith("/") || raw.length() < 2 || raw.indexOf('/', 1) >= 0) {
            throw new IllegalArgumentException("AsyncAPI header pointer must be a single top-level segment: " + raw);
        }
        String segment = raw.substring(1);
        if (segment.contains("~1")) {
            throw new IllegalArgumentException("AsyncAPI header pointer must not decode to '/': " + raw);
        }
        String decoded = segment.replace("~0", "~");
        if (!decoded.matches("[!#$%&'*+.^_`|~0-9A-Za-z-]{1,256}")) {
            throw new IllegalArgumentException("invalid AsyncAPI header name decoded from pointer: " + decoded);
        }
        return decoded;
    }

    public static String validateRuntimeExpression(String raw, String label) {
        String value = requireText(raw, "AsyncAPI " + label);
        if (value.startsWith("$message.header#")) {
            String pointer = value.substring("$message.header#".length());
            AsyncApiChannelBindingPin.validateObjectPointer(pointer, label);
            decodeHeaderPointerName(pointer);
        } else if (value.startsWith("$message.payload#")) {
            String pointer = value.substring("$message.payload#".length());
            AsyncApiChannelBindingPin.validateObjectPointer(pointer, label);
        } else {
            throw new IllegalArgumentException(
                "AsyncAPI " + label + " must start with $message.header#/ or $message.payload#/: " + raw);
        }
        return value;
    }

    static String normalizeContentType(String value) {
        String normalized = requireText(value, "AsyncAPI contentType").toLowerCase(Locale.ROOT);
        int semicolon = normalized.indexOf(';');
        String essence = semicolon >= 0 ? normalized.substring(0, semicolon).trim() : normalized;
        if (!"application/json".equals(essence) && !essence.endsWith("+json")) {
            throw new IllegalArgumentException("AsyncAPI Slice 1 supports JSON and +json content types, got: " + value);
        }
        return essence;
    }

    private static String requireText(String value, String label) {
        String trimmed = Objects.requireNonNull(value, label + " must not be null").trim();
        if (trimmed.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return trimmed;
    }

    public ObjectNode toJson() {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.put("id", id);
        node.put("operation", operation);
        node.put("majorVersion", majorVersion);
        node.put("correlationIdLocation", correlationIdLocation);
        addressLocation.ifPresent(value -> node.put("addressLocation", value));
        node.put("correlationCarrier", correlationCarrier.name());
        node.put("contentType", contentType);
        node.set("payloadSchema", payloadSchema.node());
        node.put("payloadSchemaFingerprint", payloadSchema.sha256());
        node.put("payloadMapping", payloadMappingKey);
        node.put("input", inputType);
        node.set("security", security.toJson());
        acknowledgementStatus.ifPresent(value -> node.put("acknowledgementStatus", value));
        node.put("required", required);
        node.put("sourceFingerprint", sourceFingerprint);
        return node;
    }

    public static AsyncApiReplyPin fromJson(JsonNode node) {
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("AsyncAPI reply pin must be an object");
        }
        return new AsyncApiReplyPin(
            node.path("id").asString(""),
            node.path("operation").asString(""),
            node.path("majorVersion").asInt(0),
            node.path("correlationIdLocation").asString(""),
            AsyncApiChannelBindingPin.optionalString(node, "addressLocation"),
            CorrelationCarrier.valueOf(node.path("correlationCarrier").asString("")),
            node.path("contentType").asString(""),
            new AsyncApiWireSchema(
                AsyncApiPinnedJson.canonicalize(node.path("payloadSchema")),
                node.path("payloadSchemaFingerprint").asString("")),
            node.path("payloadMapping").asString(""),
            node.path("input").asString(""),
            AsyncApiSecurityConstraint.fromJson(node.path("security")),
            node.has("acknowledgementStatus") ? Optional.of(node.path("acknowledgementStatus").asInt()) : Optional.empty(),
            node.path("required").asBoolean(true),
            node.path("sourceFingerprint").asString(""));
    }
}
