package org.pipelineframework.connector.asyncapi;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import org.pipelineframework.connector.CommandDispatchIdentity;
import org.pipelineframework.connector.ConnectorCallbackContext;
import org.pipelineframework.connector.ConnectorExecutionContext;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Projects mapped wire payloads, headers, idempotency keys, and CloudEvents framing into an AsyncApiPublishRequest. */
final class AsyncApiMessageProjector {
    private AsyncApiMessageProjector() {
    }

    static <C extends AsyncApiConnection> AsyncApiPublishRequest<C> project(
        AsyncApiOperationPin pin,
        JsonNode mappedPayload,
        JsonNode canonicalInputTree,
        C connection,
        AsyncApiProviderConfiguration runtimeConfig,
        Optional<CommandDispatchIdentity> dispatchIdentity,
        Optional<ConnectorCallbackContext> callbackContext,
        ConnectorExecutionContext executionContext
    ) {
        JsonNode payload = mappedPayload.deepCopy();
        Map<String, String> headers = new LinkedHashMap<>();

        // 1. Project authored headers from canonical input tree.
        for (Map.Entry<String, String> entry : pin.headerSources().entrySet()) {
            selectPath(canonicalInputTree, entry.getValue()).ifPresent(node -> {
                if (!node.isValueNode() || node.isNull()) {
                    throw new IllegalArgumentException("AsyncAPI header source must be a non-null scalar: " + entry.getValue());
                }
                headers.put(entry.getKey(), node.asString(""));
            });
        }

        // 2. Project explicit providerIdempotencyKey.
        Optional<String> cloudEventsId = Optional.empty();
        Optional<String> brokerDedupId = Optional.empty();
        if (pin.providerIdempotencyKey().isPresent()) {
            var keyPin = pin.providerIdempotencyKey().orElseThrow();
            String rawKey = dispatchIdentity.map(CommandDispatchIdentity::providerIdempotencyKey)
                .orElseThrow(() -> new IllegalArgumentException(
                    "AsyncAPI Command requires dispatchIdentity when providerIdempotencyKey is pinned"));
            String projected = keyPin.projectValue(rawKey);
            switch (keyPin.location()) {
                case HEADER -> {
                    String headerName = keyPin.target().orElseThrow();
                    if (containsIgnoreCase(headers, headerName)) {
                        throw new IllegalArgumentException("authored headers collide with idempotency header: " + headerName);
                    }
                    headers.put(headerName, projected);
                }
                case PAYLOAD_POINTER -> payload = injectPayloadPointer(payload, keyPin.target().orElseThrow(), projected);
                case CLOUDEVENTS_ID -> cloudEventsId = Optional.of(projected);
                case BROKER_DEDUPLICATION_ID -> brokerDedupId = Optional.of(projected);
            }
        }

        // 3. Inject reply correlation token and optional reply address when a correlated reply callback is selected.
        Optional<AsyncApiReplyPin> reply = pin.selectReply(callbackContext);
        if (reply.isPresent()) {
            var replyPin = reply.orElseThrow();
            var ctx = callbackContext.orElseThrow();
            String correlationToken = switch (replyPin.correlationCarrier()) {
                case SIGNED_RESUME_TOKEN -> ctx.resumeToken().orElseThrow(() ->
                    new IllegalArgumentException("AsyncAPI reply requires a framework-supplied signed resumeToken"));
                case CORRELATION_ID -> ctx.correlationId().orElseThrow(() ->
                    new IllegalArgumentException("AsyncAPI reply requires a framework-supplied correlationId"));
            };
            if (replyPin.payloadCorrelationPointer().isPresent()) {
                payload = injectPayloadPointer(payload, replyPin.payloadCorrelationPointer().orElseThrow(), correlationToken);
            } else if (replyPin.headerCorrelationName().isPresent()) {
                String headerName = replyPin.headerCorrelationName().orElseThrow();
                if (containsIgnoreCase(headers, headerName)) {
                    throw new IllegalArgumentException("authored headers collide with reply correlation header: " + headerName);
                }
                headers.put(headerName, correlationToken);
            }
            if (replyPin.payloadAddressPointer().isPresent() || replyPin.headerAddressName().isPresent()) {
                String replyAddress = ctx.optionalCallbackUri().map(java.net.URI::toASCIIString)
                    .or(ctx::replyAddress)
                    .orElseThrow(() -> new IllegalArgumentException(
                        "AsyncAPI reply declares addressLocation but callback context supplied no reply address or URI"));
                if (replyPin.payloadAddressPointer().isPresent()) {
                    payload = injectPayloadPointer(payload, replyPin.payloadAddressPointer().orElseThrow(), replyAddress);
                } else if (replyPin.headerAddressName().isPresent()) {
                    String headerName = replyPin.headerAddressName().orElseThrow();
                    if (containsIgnoreCase(headers, headerName)) {
                        throw new IllegalArgumentException("authored headers collide with reply address header: " + headerName);
                    }
                    headers.put(headerName, replyAddress);
                }
            }
        }

        // 4. Validate complete wire payload and headers against release-pinned schemas.
        AsyncApiWireValueValidator.validate(payload, pin.payloadSchema());
        if (pin.headersSchema().isPresent()) {
            ObjectNode headerObj = JsonNodeFactory.instance.objectNode();
            headers.forEach(headerObj::put);
            AsyncApiWireValueValidator.validate(headerObj, pin.headersSchema().orElseThrow());
        }

        // 5. Extract partition / FIFO message group key from validated wire payload.
        final JsonNode validatedPayload = payload;
        Optional<String> groupOrPartitionKey = pin.channelBinding().messageGroupIdPath()
            .or(pin.channelBinding()::partitionKeyPath)
            .map(pointer -> extractScalarAtPointer(validatedPayload, pointer));

        // 6. Apply CloudEvents framing (NONE | BINARY | STRUCTURED).
        String contentType = pin.contentType();
        byte[] payloadBytes;
        var ce = pin.cloudEvents();
        if (ce.mode() == AsyncApiCloudEventsPin.Mode.NONE) {
            payloadBytes = AsyncApiPinnedJson.canonicalize(validatedPayload).getBytes(StandardCharsets.UTF_8);
        } else {
            String specVersion = ce.specVersion().orElse("1.0");
            String ceType = ce.type().orElseThrow();
            String ceSource = AsyncApiCloudEventsPin.APPLICATION_BOUND_SOURCE.equals(ce.sourcePolicy().orElse(""))
                ? connection.defaultCloudEventsSource().orElseThrow(() -> new IllegalArgumentException(
                    "host AsyncApiConnection must supply defaultCloudEventsSource when pin declares source: APPLICATION_BOUND"))
                : ce.sourcePolicy().orElseThrow();
            String ceId = cloudEventsId.or(() -> dispatchIdentity.map(CommandDispatchIdentity::providerIdempotencyKey))
                .orElseGet(() -> UUID.randomUUID().toString());
            String ceTime = Instant.now().toString();
            Optional<String> ceSubject = ce.subjectPath().map(pointer -> extractScalarAtPointer(validatedPayload, pointer));

            if (ce.mode() == AsyncApiCloudEventsPin.Mode.BINARY) {
                putFramingHeader(headers, "ce-specversion", specVersion);
                putFramingHeader(headers, "ce-id", ceId);
                putFramingHeader(headers, "ce-type", ceType);
                putFramingHeader(headers, "ce-source", ceSource);
                putFramingHeader(headers, "ce-time", ceTime);
                ceSubject.ifPresent(subject -> putFramingHeader(headers, "ce-subject", subject));
                payloadBytes = AsyncApiPinnedJson.canonicalize(validatedPayload).getBytes(StandardCharsets.UTF_8);
            } else {
                ObjectNode envelope = JsonNodeFactory.instance.objectNode();
                envelope.put("specversion", specVersion);
                envelope.put("id", ceId);
                envelope.put("type", ceType);
                envelope.put("source", ceSource);
                envelope.put("time", ceTime);
                envelope.put("datacontenttype", pin.contentType());
                ceSubject.ifPresent(subject -> envelope.put("subject", subject));
                envelope.set("data", validatedPayload);
                contentType = "application/cloudevents+json";
                payloadBytes = AsyncApiPinnedJson.canonicalize(envelope).getBytes(StandardCharsets.UTF_8);
            }
        }

        if (payloadBytes.length > runtimeConfig.effectiveMaxMessageBytes()) {
            throw new IllegalArgumentException("AsyncAPI framed payload exceeds configured maxMessageBytes ("
                + payloadBytes.length + " > " + runtimeConfig.effectiveMaxMessageBytes() + ")");
        }

        return new AsyncApiPublishRequest<>(
            connection,
            pin,
            payloadBytes,
            contentType,
            headers,
            groupOrPartitionKey,
            brokerDedupId,
            runtimeConfig.effectiveSendTimeout(),
            runtimeConfig.effectiveMaxMessageBytes(),
            executionContext);
    }

    static JsonNode injectPayloadPointer(JsonNode root, String pointer, String value) {
        if (!(root instanceof ObjectNode object)) {
            throw new IllegalArgumentException("AsyncAPI payload pointer injection requires an object payload");
        }
        ObjectNode copy = object.deepCopy();
        String[] segments = pointer.substring(1).split("/", -1);
        ObjectNode current = copy;
        for (int i = 0; i < segments.length - 1; i++) {
            String field = decodePointerSegment(segments[i]);
            JsonNode child = current.get(field);
            if (child == null) {
                current = current.putObject(field);
            } else if (child instanceof ObjectNode childObj) {
                current = childObj;
            } else {
                throw new IllegalArgumentException("AsyncAPI payload injection traverses a non-object at " + pointer);
            }
        }
        String leaf = decodePointerSegment(segments[segments.length - 1]);
        if (current.has(leaf)) {
            throw new IllegalArgumentException("mapped AsyncAPI payload contains reserved runtime-supplied field: " + pointer);
        }
        current.put(leaf, value);
        return copy;
    }

    private static String extractScalarAtPointer(JsonNode root, String pointer) {
        JsonNode current = root;
        for (String raw : pointer.substring(1).split("/", -1)) {
            String field = decodePointerSegment(raw);
            if (!current.isObject() || !current.has(field)) {
                throw new IllegalArgumentException("required AsyncAPI field missing at " + pointer);
            }
            current = current.get(field);
        }
        if (!current.isValueNode() || current.isNull() || current.asString("").isBlank()) {
            throw new IllegalArgumentException("AsyncAPI field at " + pointer + " must be a non-blank scalar");
        }
        return current.asString("").trim();
    }

    private static Optional<JsonNode> selectPath(JsonNode root, String dottedPath) {
        JsonNode current = root;
        for (String field : dottedPath.split("\\.")) {
            if (!current.isObject() || !current.has(field)) return Optional.empty();
            current = current.get(field);
        }
        return Optional.of(current);
    }

    private static void putFramingHeader(Map<String, String> headers, String headerName, String value) {
        if (containsIgnoreCase(headers, headerName)) {
            throw new IllegalArgumentException("CloudEvents framing header collides with existing header: " + headerName);
        }
        headers.put(headerName, value);
    }

    private static boolean containsIgnoreCase(Map<String, String> headers, String target) {
        String lower = target.toLowerCase(Locale.ROOT);
        return headers.keySet().stream().anyMatch(key -> key.toLowerCase(Locale.ROOT).equals(lower));
    }

    private static String decodePointerSegment(String segment) {
        return segment.replace("~1", "/").replace("~0", "~");
    }
}
