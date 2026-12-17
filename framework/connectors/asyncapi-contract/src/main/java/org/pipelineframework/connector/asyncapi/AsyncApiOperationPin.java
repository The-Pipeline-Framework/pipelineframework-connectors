package org.pipelineframework.connector.asyncapi;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import org.pipelineframework.connector.CommandCapabilities;
import org.pipelineframework.connector.CommandExecutionPosture;
import org.pipelineframework.connector.ConnectorCallbackContext;
import org.pipelineframework.connector.ConnectorOperationKind;
import org.pipelineframework.connector.ConnectorProviderId;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Immutable runtime pin for one release-selected AsyncAPI 3.0 outbound send capability. */
public record AsyncApiOperationPin(
    String operation,
    int majorVersion,
    String inputType,
    String outputType,
    String channel,
    String message,
    String payloadFormat,
    String contentType,
    AsyncApiChannelBindingPin channelBinding,
    AsyncApiCloudEventsPin cloudEvents,
    AsyncApiWireSchema payloadSchema,
    String payloadMappingKey,
    Optional<AsyncApiWireSchema> headersSchema,
    Map<String, String> headerSources,
    AsyncApiSecurityConstraint security,
    Optional<AsyncApiIdempotencyKeyPin> providerIdempotencyKey,
    AsyncApiAckPin acknowledgement,
    Optional<AsyncApiReplyPin> reply,
    String sourceFingerprint,
    String operationFingerprint
) {
    public static final String JSON_SCHEMA_FORMAT = "JSON_SCHEMA";

    public AsyncApiOperationPin(
        String operation,
        int majorVersion,
        String inputType,
        String outputType,
        String channel,
        String message,
        String contentType,
        AsyncApiChannelBindingPin channelBinding,
        AsyncApiCloudEventsPin cloudEvents,
        AsyncApiWireSchema payloadSchema,
        String payloadMappingKey,
        Optional<AsyncApiWireSchema> headersSchema,
        Map<String, String> headerSources,
        AsyncApiSecurityConstraint security,
        Optional<AsyncApiIdempotencyKeyPin> providerIdempotencyKey,
        AsyncApiAckPin acknowledgement,
        Optional<AsyncApiReplyPin> reply,
        String sourceFingerprint
    ) {
        this(operation, majorVersion, inputType, outputType, channel, message, JSON_SCHEMA_FORMAT, contentType,
            channelBinding, cloudEvents, payloadSchema, payloadMappingKey, headersSchema, headerSources, security,
            providerIdempotencyKey, acknowledgement, reply, sourceFingerprint,
            fingerprint(
                ConnectorProviderId.of(operation).value(), majorVersion,
                requireText(inputType, "AsyncAPI canonical input type"),
                requireText(outputType, "AsyncAPI canonical output type"),
                requireText(channel, "AsyncAPI channel"),
                requireText(message, "AsyncAPI message"),
                JSON_SCHEMA_FORMAT,
                AsyncApiReplyPin.normalizeContentType(contentType),
                Objects.requireNonNull(channelBinding, "AsyncAPI channelBinding must not be null"),
                Objects.requireNonNull(cloudEvents, "AsyncAPI cloudEvents must not be null"),
                Objects.requireNonNull(payloadSchema, "AsyncAPI payloadSchema must not be null"),
                ConnectorProviderId.of(payloadMappingKey).value(),
                Objects.requireNonNull(headersSchema, "AsyncAPI headersSchema must not be null"),
                normalizeHeaderSources(headerSources),
                Objects.requireNonNull(security, "AsyncAPI security must not be null"),
                Objects.requireNonNull(providerIdempotencyKey, "AsyncAPI providerIdempotencyKey must not be null"),
                Objects.requireNonNull(acknowledgement, "AsyncAPI acknowledgement must not be null"),
                Objects.requireNonNull(reply, "AsyncAPI reply must not be null"),
                digest(sourceFingerprint, "AsyncAPI sourceFingerprint")));
    }

    public AsyncApiOperationPin {
        operation = ConnectorProviderId.of(operation).value();
        if (majorVersion < 1) throw new IllegalArgumentException("AsyncAPI operation majorVersion must be positive");
        inputType = requireText(inputType, "AsyncAPI canonical input type");
        outputType = requireText(outputType, "AsyncAPI canonical output type");
        channel = requireText(channel, "AsyncAPI channel");
        message = requireText(message, "AsyncAPI message");
        payloadFormat = requireText(payloadFormat, "AsyncAPI payloadFormat");
        if (!JSON_SCHEMA_FORMAT.equals(payloadFormat)) {
            throw new IllegalArgumentException("unsupported AsyncAPI payloadFormat: " + payloadFormat);
        }
        contentType = AsyncApiReplyPin.normalizeContentType(contentType);
        channelBinding = Objects.requireNonNull(channelBinding, "AsyncAPI channelBinding must not be null");
        cloudEvents = Objects.requireNonNull(cloudEvents, "AsyncAPI cloudEvents must not be null");
        if (AsyncApiProtocol.EVENTBRIDGE.equals(channelBinding.protocol())
            && cloudEvents.mode() == AsyncApiCloudEventsPin.Mode.BINARY) {
            throw new IllegalArgumentException(
                "EventBridge does not support arbitrary custom headers; use CloudEvents STRUCTURED or NONE");
        }
        payloadSchema = Objects.requireNonNull(payloadSchema, "AsyncAPI payloadSchema must not be null");
        payloadMappingKey = ConnectorProviderId.of(payloadMappingKey).value();
        headersSchema = Objects.requireNonNull(headersSchema, "AsyncAPI headersSchema must not be null");
        headerSources = normalizeHeaderSources(headerSources);
        security = Objects.requireNonNull(security, "AsyncAPI security must not be null");
        providerIdempotencyKey = Objects.requireNonNull(providerIdempotencyKey,
            "AsyncAPI providerIdempotencyKey must not be null");
        if (providerIdempotencyKey.isPresent()) {
            providerIdempotencyKey.orElseThrow().validateFor(channelBinding.protocol(), cloudEvents);
        }
        acknowledgement = Objects.requireNonNull(acknowledgement, "AsyncAPI acknowledgement must not be null");
        reply = Objects.requireNonNull(reply, "AsyncAPI reply must not be null");
        if (reply.isPresent()) {
            AsyncApiReplyPin r = reply.orElseThrow();
            if (!r.operation().equals(operation) || r.majorVersion() != majorVersion) {
                throw new IllegalArgumentException("AsyncAPI reply belongs to a different Command");
            }
            if (!r.required()) {
                throw new IllegalArgumentException("AsyncAPI reply pin must be required");
            }
        }
        if (AsyncApiProtocol.EVENTBRIDGE.equals(channelBinding.protocol())) {
            if (!headerSources.isEmpty()) {
                throw new IllegalArgumentException(
                    "EventBridge does not support custom message headers; remove headerSources");
            }
            if (reply.isPresent()
                && (reply.orElseThrow().headerCorrelationPointer().isPresent()
                    || reply.orElseThrow().headerAddressPointer().isPresent())) {
                throw new IllegalArgumentException(
                    "EventBridge does not support $message.header#/ reply pointers; use $message.payload#/");
            }
        }
        validateRuntimeCollisions(headerSources, cloudEvents, providerIdempotencyKey, reply, payloadSchema);
        sourceFingerprint = digest(sourceFingerprint, "AsyncAPI sourceFingerprint");
        operationFingerprint = digest(operationFingerprint, "AsyncAPI operationFingerprint");
        String expected = fingerprint(operation, majorVersion, inputType, outputType, channel, message, payloadFormat,
            contentType, channelBinding, cloudEvents, payloadSchema, payloadMappingKey, headersSchema, headerSources,
            security, providerIdempotencyKey, acknowledgement, reply, sourceFingerprint);
        if (!expected.equals(operationFingerprint)) {
            throw new IllegalArgumentException("AsyncAPI operation fingerprint mismatch");
        }
    }

    public ConnectorOperationKind kind() {
        return ConnectorOperationKind.COMMAND;
    }

    public String identity() {
        return ConnectorOperationKind.COMMAND.value() + ":" + operation + ":" + majorVersion;
    }

    public CommandCapabilities commandCapabilities() {
        boolean idempotent = providerIdempotencyKey.map(AsyncApiIdempotencyKeyPin::advertisesProviderIdempotency)
            .orElse(false);
        return new CommandCapabilities(true, idempotent, false, CommandExecutionPosture.UNSPECIFIED,
            acknowledgement.confirmation(), false, Set.of(AsyncApiPublishResult.BROKER_MESSAGE_REFERENCE_KIND));
    }

    /** Payload JSON Pointers injected by the framework at runtime and excluded from authored canonical input mapping. */
    public List<String> runtimeSuppliedPaths() {
        Set<String> pointers = new LinkedHashSet<>();
        providerIdempotencyKey
            .filter(key -> key.location() == AsyncApiIdempotencyKeyPin.Location.PAYLOAD_POINTER)
            .flatMap(AsyncApiIdempotencyKeyPin::target)
            .ifPresent(pointers::add);
        reply.flatMap(AsyncApiReplyPin::payloadCorrelationPointer).ifPresent(pointers::add);
        reply.flatMap(AsyncApiReplyPin::payloadAddressPointer).ifPresent(pointers::add);
        return pointers.stream().sorted().toList();
    }

    public Optional<AsyncApiReplyPin> selectReply(Optional<ConnectorCallbackContext> context) {
        Objects.requireNonNull(context, "AsyncAPI callback context must not be null");
        if (context.isEmpty()) {
            if (reply.isPresent() && reply.orElseThrow().required()) {
                throw new IllegalArgumentException("AsyncAPI Command requires its selected reply callback context");
            }
            return Optional.empty();
        }
        AsyncApiReplyPin pinned = reply.orElseThrow(() ->
            new IllegalArgumentException("AsyncAPI Command has no pinned reply callback"));
        if (!pinned.id().equals(context.orElseThrow().callbackId())) {
            throw new IllegalArgumentException("AsyncAPI Command callback context is not pinned: "
                + context.orElseThrow().callbackId());
        }
        return Optional.of(pinned);
    }

    public ObjectNode toJson() {
        ObjectNode node = fields(operation, majorVersion, inputType, outputType, channel, message, payloadFormat,
            contentType, channelBinding, cloudEvents, payloadSchema, payloadMappingKey, headersSchema, headerSources,
            security, providerIdempotencyKey, acknowledgement, reply, sourceFingerprint);
        node.put("operationFingerprint", operationFingerprint);
        return node;
    }

    public static AsyncApiOperationPin fromJson(JsonNode node) {
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("AsyncAPI operation pin must be an object");
        }
        Map<String, String> headerSources = new LinkedHashMap<>();
        if (node.path("headerSources").isObject()) {
            node.path("headerSources").properties()
                .forEach(entry -> headerSources.put(entry.getKey(), entry.getValue().asString("")));
        }
        Optional<AsyncApiWireSchema> headersSchema = node.has("headersSchema")
            ? Optional.of(new AsyncApiWireSchema(
                AsyncApiPinnedJson.canonicalize(node.path("headersSchema")),
                node.path("headersSchemaFingerprint").asString("")))
            : Optional.empty();
        Optional<AsyncApiIdempotencyKeyPin> idempotency = node.has("providerIdempotencyKey")
            ? Optional.of(AsyncApiIdempotencyKeyPin.fromJson(node.path("providerIdempotencyKey")))
            : Optional.empty();
        Optional<AsyncApiReplyPin> reply = node.has("reply")
            ? Optional.of(AsyncApiReplyPin.fromJson(node.path("reply")))
            : Optional.empty();
        return new AsyncApiOperationPin(
            node.path("operation").asString(""),
            node.path("majorVersion").asInt(0),
            node.path("input").asString(""),
            node.path("output").asString(""),
            node.path("channel").asString(""),
            node.path("message").asString(""),
            node.path("payloadFormat").asString(""),
            node.path("contentType").asString(""),
            AsyncApiChannelBindingPin.fromJson(node.path("channelBinding")),
            AsyncApiCloudEventsPin.fromJson(node.path("cloudEvents")),
            new AsyncApiWireSchema(
                AsyncApiPinnedJson.canonicalize(node.path("payloadSchema")),
                node.path("payloadSchemaFingerprint").asString("")),
            node.path("payloadMapping").asString(""),
            headersSchema,
            headerSources,
            AsyncApiSecurityConstraint.fromJson(node.path("security")),
            idempotency,
            AsyncApiAckPin.fromJson(node.path("acknowledgement")),
            reply,
            node.path("sourceFingerprint").asString(""),
            node.path("operationFingerprint").asString(""));
    }

    private static void validateRuntimeCollisions(
        Map<String, String> headerSources,
        AsyncApiCloudEventsPin cloudEvents,
        Optional<AsyncApiIdempotencyKeyPin> idempotencyKey,
        Optional<AsyncApiReplyPin> reply,
        AsyncApiWireSchema payloadSchema
    ) {
        Set<String> reservedHeaders = new LinkedHashSet<>();
        if (cloudEvents.mode() == AsyncApiCloudEventsPin.Mode.BINARY) {
            reservedHeaders.add("ce-specversion");
            reservedHeaders.add("ce-id");
            reservedHeaders.add("ce-type");
            reservedHeaders.add("ce-source");
            reservedHeaders.add("ce-time");
            if (cloudEvents.subjectPath().isPresent()) {
                reservedHeaders.add("ce-subject");
            }
        }
        idempotencyKey.filter(k -> k.location() == AsyncApiIdempotencyKeyPin.Location.HEADER)
            .flatMap(AsyncApiIdempotencyKeyPin::target)
            .map(name -> name.toLowerCase(Locale.ROOT))
            .ifPresent(name -> {
                if (!reservedHeaders.add(name)) {
                    throw new IllegalArgumentException("idempotency header collides with reserved framing header: " + name);
                }
            });
        reply.flatMap(AsyncApiReplyPin::headerCorrelationName)
            .map(name -> name.toLowerCase(Locale.ROOT))
            .ifPresent(name -> {
                if (!reservedHeaders.add(name)) {
                    throw new IllegalArgumentException("reply correlationId header collides with reserved header: " + name);
                }
            });
        reply.flatMap(AsyncApiReplyPin::headerAddressName)
            .map(name -> name.toLowerCase(Locale.ROOT))
            .ifPresent(name -> {
                if (!reservedHeaders.add(name)) {
                    throw new IllegalArgumentException("reply address header collides with reserved header: " + name);
                }
            });
        for (String authoredHeader : headerSources.keySet()) {
            if (reservedHeaders.contains(authoredHeader.toLowerCase(Locale.ROOT))) {
                throw new IllegalArgumentException("authored header collides with reserved runtime header: " + authoredHeader);
            }
        }
        Set<String> payloadPointers = new LinkedHashSet<>();
        List<String> allPayloadTargets = new ArrayList<>();
        idempotencyKey.filter(k -> k.location() == AsyncApiIdempotencyKeyPin.Location.PAYLOAD_POINTER)
            .flatMap(AsyncApiIdempotencyKeyPin::target)
            .ifPresent(allPayloadTargets::add);
        reply.flatMap(AsyncApiReplyPin::payloadCorrelationPointer).ifPresent(allPayloadTargets::add);
        reply.flatMap(AsyncApiReplyPin::payloadAddressPointer).ifPresent(allPayloadTargets::add);
        for (String pointer : allPayloadTargets) {
            if (!payloadPointers.add(pointer)) {
                throw new IllegalArgumentException("duplicate runtime-supplied payload pointer: " + pointer);
            }
            validateStringSchemaAtPointer(payloadSchema.node(), pointer);
        }
    }

    private static void validateStringSchemaAtPointer(JsonNode root, String pointer) {
        JsonNode current = root;
        for (String raw : pointer.substring(1).split("/", -1)) {
            String field = raw.replace("~1", "/").replace("~0", "~");
            if (!"object".equals(current.path("type").asString("")) || !current.path("properties").has(field)) {
                throw new IllegalArgumentException("runtime-supplied payload pointer must traverse declared schema properties: " + pointer);
            }
            current = current.path("properties").path(field);
        }
        if (!"string".equals(current.path("type").asString(""))) {
            throw new IllegalArgumentException("runtime-supplied payload pointer must target a string field: " + pointer);
        }
    }

    private static Map<String, String> normalizeHeaderSources(Map<String, String> raw) {
        Objects.requireNonNull(raw, "AsyncAPI headerSources must not be null");
        if (raw.size() > 64) throw new IllegalArgumentException("AsyncAPI headerSources exceed limit");
        Map<String, String> sorted = new LinkedHashMap<>();
        raw.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry -> {
            String header = requireText(entry.getKey(), "AsyncAPI header name");
            String source = requireText(entry.getValue(), "AsyncAPI header source field");
            if (!header.matches("[!#$%&'*+.^_`|~0-9A-Za-z-]{1,256}")) {
                throw new IllegalArgumentException("invalid AsyncAPI header name: " + header);
            }
            if (!source.matches("[A-Za-z][A-Za-z0-9_]*(?:\\.[A-Za-z][A-Za-z0-9_]*)*")) {
                throw new IllegalArgumentException("invalid AsyncAPI header source path: " + source);
            }
            sorted.put(header, source);
        });
        return Map.copyOf(sorted);
    }

    private static String fingerprint(
        String operation,
        int majorVersion,
        String inputType,
        String outputType,
        String channel,
        String message,
        String payloadFormat,
        String contentType,
        AsyncApiChannelBindingPin channelBinding,
        AsyncApiCloudEventsPin cloudEvents,
        AsyncApiWireSchema payloadSchema,
        String payloadMappingKey,
        Optional<AsyncApiWireSchema> headersSchema,
        Map<String, String> headerSources,
        AsyncApiSecurityConstraint security,
        Optional<AsyncApiIdempotencyKeyPin> providerIdempotencyKey,
        AsyncApiAckPin acknowledgement,
        Optional<AsyncApiReplyPin> reply,
        String sourceFingerprint
    ) {
        return AsyncApiPinnedJson.sha256(AsyncApiPinnedJson.canonicalize(fields(operation, majorVersion, inputType,
            outputType, channel, message, payloadFormat, contentType, channelBinding, cloudEvents, payloadSchema,
            payloadMappingKey, headersSchema, headerSources, security, providerIdempotencyKey, acknowledgement, reply,
            sourceFingerprint)));
    }

    private static ObjectNode fields(
        String operation,
        int majorVersion,
        String inputType,
        String outputType,
        String channel,
        String message,
        String payloadFormat,
        String contentType,
        AsyncApiChannelBindingPin channelBinding,
        AsyncApiCloudEventsPin cloudEvents,
        AsyncApiWireSchema payloadSchema,
        String payloadMappingKey,
        Optional<AsyncApiWireSchema> headersSchema,
        Map<String, String> headerSources,
        AsyncApiSecurityConstraint security,
        Optional<AsyncApiIdempotencyKeyPin> providerIdempotencyKey,
        AsyncApiAckPin acknowledgement,
        Optional<AsyncApiReplyPin> reply,
        String sourceFingerprint
    ) {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.put("operation", operation);
        node.put("kind", ConnectorOperationKind.COMMAND.value());
        node.put("majorVersion", majorVersion);
        node.put("input", inputType);
        node.put("output", outputType);
        node.put("channel", channel);
        node.put("message", message);
        node.put("payloadFormat", payloadFormat);
        node.put("contentType", contentType);
        node.set("channelBinding", channelBinding.toJson());
        node.set("cloudEvents", cloudEvents.toJson());
        node.set("payloadSchema", payloadSchema.node());
        node.put("payloadSchemaFingerprint", payloadSchema.sha256());
        node.put("payloadMapping", payloadMappingKey);
        headersSchema.ifPresent(schema -> {
            node.set("headersSchema", schema.node());
            node.put("headersSchemaFingerprint", schema.sha256());
        });
        if (!headerSources.isEmpty()) {
            ObjectNode sources = node.putObject("headerSources");
            headerSources.forEach(sources::put);
        }
        node.set("security", security.toJson());
        providerIdempotencyKey.ifPresent(value -> node.set("providerIdempotencyKey", value.toJson()));
        node.set("acknowledgement", acknowledgement.toJson());
        reply.ifPresent(value -> node.set("reply", value.toJson()));
        node.put("sourceFingerprint", sourceFingerprint);
        return node;
    }

    private static String digest(String value, String subject) {
        String result = requireText(value, subject).toLowerCase(Locale.ROOT);
        if (!result.matches("[0-9a-f]{64}")) throw new IllegalArgumentException(subject + " must be SHA-256 hex");
        return result;
    }

    private static String requireText(String value, String subject) {
        String result = Objects.requireNonNull(value, subject + " must not be null").trim();
        if (result.isEmpty()) throw new IllegalArgumentException(subject + " must not be blank");
        return result;
    }
}
