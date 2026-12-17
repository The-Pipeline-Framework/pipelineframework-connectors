package org.pipelineframework.connector.asyncapi;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Selected AsyncAPI 3.0 security compatibility constraint; host connections satisfy it without storing secrets in pins. */
public record AsyncApiSecurityConstraint(List<AsyncApiSecurityRequirement> requirements) {
    public AsyncApiSecurityConstraint {
        Objects.requireNonNull(requirements, "AsyncAPI security requirements must not be null");
        if (requirements.size() > 16) {
            throw new IllegalArgumentException("AsyncAPI security requirements exceed limit");
        }
        requirements = requirements.stream()
            .sorted(Comparator.comparing(AsyncApiSecurityRequirement::scheme))
            .toList();
        if (requirements.stream().map(AsyncApiSecurityRequirement::scheme).distinct().count() != requirements.size()) {
            throw new IllegalArgumentException("AsyncAPI security constraint contains duplicate schemes");
        }
    }

    public static AsyncApiSecurityConstraint none() {
        return new AsyncApiSecurityConstraint(List.of());
    }

    public ObjectNode toJson() {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        ArrayNode items = node.putArray("requirements");
        requirements.forEach(item -> items.add(item.toJson()));
        return node;
    }

    public static AsyncApiSecurityConstraint fromJson(JsonNode node) {
        if (node == null || !node.isObject() || !node.path("requirements").isArray()) {
            throw new IllegalArgumentException("AsyncAPI security constraint must contain requirements array");
        }
        List<AsyncApiSecurityRequirement> items = new ArrayList<>();
        node.path("requirements").forEach(entry -> items.add(AsyncApiSecurityRequirement.fromJson(entry)));
        return new AsyncApiSecurityConstraint(items);
    }
}
