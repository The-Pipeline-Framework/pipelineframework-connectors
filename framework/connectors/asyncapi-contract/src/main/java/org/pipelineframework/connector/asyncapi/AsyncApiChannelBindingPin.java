package org.pipelineframework.connector.asyncapi;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Protocol-specific logical binding metadata pinned at import time; never holds physical endpoints or ARNs. */
public record AsyncApiChannelBindingPin(
    String protocol,
    Optional<String> eventSource,
    Optional<String> detailType,
    Optional<String> messageGroupIdPath,
    Optional<String> partitionKeyPath,
    Optional<String> relativePathTemplate
) {
    public AsyncApiChannelBindingPin {
        protocol = AsyncApiProtocol.normalize(protocol);
        eventSource = optionalText(eventSource, "eventSource");
        detailType = optionalText(detailType, "detailType");
        messageGroupIdPath = optionalPointer(messageGroupIdPath, "messageGroupIdPath");
        partitionKeyPath = optionalPointer(partitionKeyPath, "partitionKeyPath");
        relativePathTemplate = optionalRelativePath(relativePathTemplate);

        if (AsyncApiProtocol.EVENTBRIDGE.equals(protocol)) {
            if (eventSource.isEmpty() || detailType.isEmpty()) {
                throw new IllegalArgumentException("eventbridge binding requires both eventSource and detailType");
            }
            if (messageGroupIdPath.isPresent() || relativePathTemplate.isPresent()) {
                throw new IllegalArgumentException("eventbridge binding does not allow messageGroupIdPath or relativePathTemplate");
            }
        } else {
            if (eventSource.isPresent() || detailType.isPresent()) {
                throw new IllegalArgumentException("eventSource and detailType are valid only for eventbridge bindings");
            }
        }
        if (AsyncApiProtocol.isFifo(protocol) && messageGroupIdPath.isEmpty()) {
            throw new IllegalArgumentException(protocol + " binding requires messageGroupIdPath");
        }
        if (!AsyncApiProtocol.isFifo(protocol) && messageGroupIdPath.isPresent()) {
            throw new IllegalArgumentException("messageGroupIdPath is valid only for FIFO bindings");
        }
        if (!AsyncApiProtocol.HTTP.equals(protocol) && relativePathTemplate.isPresent()) {
            throw new IllegalArgumentException("relativePathTemplate is valid only for http bindings");
        }
    }

    public ObjectNode toJson() {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.put("protocol", protocol);
        eventSource.ifPresent(value -> node.put("eventSource", value));
        detailType.ifPresent(value -> node.put("detailType", value));
        messageGroupIdPath.ifPresent(value -> node.put("messageGroupIdPath", value));
        partitionKeyPath.ifPresent(value -> node.put("partitionKeyPath", value));
        relativePathTemplate.ifPresent(value -> node.put("relativePathTemplate", value));
        return node;
    }

    public static AsyncApiChannelBindingPin fromJson(JsonNode node) {
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("AsyncAPI channelBinding must be an object");
        }
        return new AsyncApiChannelBindingPin(
            node.path("protocol").asString(""),
            optionalString(node, "eventSource"),
            optionalString(node, "detailType"),
            optionalString(node, "messageGroupIdPath"),
            optionalString(node, "partitionKeyPath"),
            optionalString(node, "relativePathTemplate"));
    }

    static Optional<String> optionalString(JsonNode node, String field) {
        JsonNode value = node.path(field);
        return value.isString() ? Optional.of(value.textValue()) : Optional.empty();
    }

    static Optional<String> optionalText(Optional<String> value, String label) {
        Objects.requireNonNull(value, label + " must not be null");
        return value.map(raw -> {
            String trimmed = raw.trim();
            if (trimmed.isEmpty() || trimmed.length() > 512 || trimmed.codePoints().anyMatch(Character::isISOControl)) {
                throw new IllegalArgumentException("invalid AsyncAPI " + label);
            }
            return trimmed;
        });
    }

    static Optional<String> optionalPointer(Optional<String> value, String label) {
        Objects.requireNonNull(value, label + " must not be null");
        return value.map(raw -> validateObjectPointer(raw, label));
    }

    public static String validateObjectPointer(String raw, String label) {
        String pointer = Objects.requireNonNull(raw, label + " must not be null").trim();
        if (!pointer.startsWith("/") || pointer.length() > 1024 || pointer.matches(".*~(?![01]).*")
            || pointer.codePoints().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException(label + " must be a bounded JSON Pointer: " + raw);
        }
        List<String> segments = Arrays.stream(pointer.substring(1).split("/", -1))
            .map(segment -> segment.replace("~1", "/").replace("~0", "~")).toList();
        if (segments.isEmpty() || segments.size() > 32
            || segments.stream().anyMatch(s -> s.isEmpty() || s.matches("[0-9]+") || s.contains("*") || s.contains("[") || s.contains("]"))) {
            throw new IllegalArgumentException(label + " must traverse bounded object fields only: " + raw);
        }
        return pointer;
    }

    private static Optional<String> optionalRelativePath(Optional<String> value) {
        Objects.requireNonNull(value, "relativePathTemplate must not be null");
        return value.map(raw -> {
            String path = raw.trim();
            if (!path.startsWith("/") || path.startsWith("//") || path.contains("?") || path.contains("#")
                || path.contains("://") || path.matches(".*(?:^|/)\\.{1,2}(?:/|$).*") || path.contains("\\")
                || path.contains("{") || path.contains("}")
                || path.codePoints().anyMatch(Character::isISOControl)) {
                throw new IllegalArgumentException(
                    "AsyncAPI HTTP relativePathTemplate must be a literal safe origin-relative path without template placeholders");
            }
            return path;
        });
    }
}
