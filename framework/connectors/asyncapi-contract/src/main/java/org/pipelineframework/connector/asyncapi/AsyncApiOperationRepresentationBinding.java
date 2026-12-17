package org.pipelineframework.connector.asyncapi;

import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

import org.pipelineframework.connector.ConnectorProviderId;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Compiler-pinned runtime representation binding for one AsyncAPI mapping key. */
public record AsyncApiOperationRepresentationBinding(
    String mappingKey,
    AsyncApiRepresentationMode mode,
    Optional<String> representationType,
    Optional<String> mapperType,
    String mappingFingerprint
) {
    public AsyncApiOperationRepresentationBinding {
        mappingKey = ConnectorProviderId.of(mappingKey).value();
        mode = Objects.requireNonNull(mode, "AsyncAPI representation mode must not be null");
        representationType = Objects.requireNonNull(representationType, "representationType must not be null");
        mapperType = Objects.requireNonNull(mapperType, "mapperType must not be null");
        if (mode == AsyncApiRepresentationMode.DIRECT) {
            if (representationType.isPresent() || mapperType.isPresent()) {
                throw new IllegalArgumentException("DIRECT AsyncAPI mapping must not declare representationType or mapperType");
            }
        } else if (representationType.isEmpty() || mapperType.isEmpty()) {
            throw new IllegalArgumentException(mode + " AsyncAPI mapping requires both representationType and mapperType");
        }
        mappingFingerprint = Objects.requireNonNull(mappingFingerprint, "mappingFingerprint must not be null")
            .trim().toLowerCase(Locale.ROOT);
        if (!mappingFingerprint.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("AsyncAPI mappingFingerprint must be SHA-256 hex");
        }
    }

    public ObjectNode toJson() {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.put("mappingKey", mappingKey);
        node.put("mode", mode.name());
        representationType.ifPresent(value -> node.put("representationType", value));
        mapperType.ifPresent(value -> node.put("mapperType", value));
        node.put("mappingFingerprint", mappingFingerprint);
        return node;
    }

    public static AsyncApiOperationRepresentationBinding fromJson(JsonNode node) {
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("AsyncAPI representation binding must be an object");
        }
        return new AsyncApiOperationRepresentationBinding(
            node.path("mappingKey").asString(""),
            AsyncApiRepresentationMode.valueOf(node.path("mode").asString("")),
            AsyncApiChannelBindingPin.optionalString(node, "representationType"),
            AsyncApiChannelBindingPin.optionalString(node, "mapperType"),
            node.path("mappingFingerprint").asString(""));
    }
}
