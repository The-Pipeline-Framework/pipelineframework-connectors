package org.pipelineframework.connector.asyncapi;

import java.util.Objects;
import java.util.Optional;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Explicit CloudEvents framing policy pinned at import time. */
public record AsyncApiCloudEventsPin(
    Mode mode,
    Optional<String> specVersion,
    Optional<String> type,
    Optional<String> sourcePolicy,
    Optional<String> subjectPath
) {
    public enum Mode { NONE, BINARY, STRUCTURED }

    public static final String APPLICATION_BOUND_SOURCE = "APPLICATION_BOUND";

    public AsyncApiCloudEventsPin {
        mode = Objects.requireNonNull(mode, "CloudEvents mode must not be null");
        specVersion = AsyncApiChannelBindingPin.optionalText(specVersion, "CloudEvents specVersion");
        type = AsyncApiChannelBindingPin.optionalText(type, "CloudEvents type");
        sourcePolicy = AsyncApiChannelBindingPin.optionalText(sourcePolicy, "CloudEvents source");
        subjectPath = AsyncApiChannelBindingPin.optionalPointer(subjectPath, "CloudEvents subjectPath");
        if (mode == Mode.NONE) {
            if (specVersion.isPresent() || type.isPresent() || sourcePolicy.isPresent() || subjectPath.isPresent()) {
                throw new IllegalArgumentException("CloudEvents metadata is forbidden when mode is NONE");
            }
        } else {
            String version = specVersion.orElse("1.0");
            if (!"1.0".equals(version)) {
                throw new IllegalArgumentException("unsupported CloudEvents specVersion: " + version);
            }
            specVersion = Optional.of(version);
            if (type.isEmpty()) {
                throw new IllegalArgumentException("CloudEvents BINARY/STRUCTURED mode requires explicit type");
            }
            if (sourcePolicy.isEmpty()) {
                sourcePolicy = Optional.of(APPLICATION_BOUND_SOURCE);
            }
        }
    }

    public static AsyncApiCloudEventsPin none() {
        return new AsyncApiCloudEventsPin(Mode.NONE, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    public ObjectNode toJson() {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.put("mode", mode.name());
        specVersion.ifPresent(value -> node.put("specVersion", value));
        type.ifPresent(value -> node.put("type", value));
        sourcePolicy.ifPresent(value -> node.put("source", value));
        subjectPath.ifPresent(value -> node.put("subjectPath", value));
        return node;
    }

    public static AsyncApiCloudEventsPin fromJson(JsonNode node) {
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("AsyncAPI cloudEvents must be an object");
        }
        return new AsyncApiCloudEventsPin(
            Mode.valueOf(node.path("mode").asString("")),
            AsyncApiChannelBindingPin.optionalString(node, "specVersion"),
            AsyncApiChannelBindingPin.optionalString(node, "type"),
            AsyncApiChannelBindingPin.optionalString(node, "source"),
            AsyncApiChannelBindingPin.optionalString(node, "subjectPath"));
    }
}
