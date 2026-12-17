package org.pipelineframework.connector.asyncapi;

import java.util.List;
import java.util.Objects;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** One selected AsyncAPI 3.0 security scheme compatibility requirement; carries no credentials. */
public record AsyncApiSecurityRequirement(String scheme, String type, List<String> scopes) {
    public AsyncApiSecurityRequirement {
        scheme = requireText(scheme, "AsyncAPI security scheme");
        type = requireText(type, "AsyncAPI security type");
        scopes = List.copyOf(Objects.requireNonNull(scopes, "AsyncAPI security scopes must not be null"));
        for (String scope : scopes) {
            requireText(scope, "AsyncAPI security scope");
        }
    }

    public ObjectNode toJson() {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.put("scheme", scheme);
        node.put("type", type);
        ArrayNode scopeNodes = node.putArray("scopes");
        scopes.forEach(scopeNodes::add);
        return node;
    }

    public static AsyncApiSecurityRequirement fromJson(JsonNode node) {
        if (node == null || !node.isObject()) {
            throw new IllegalArgumentException("AsyncAPI security requirement must be an object");
        }
        List<String> scopes = new java.util.ArrayList<>();
        if (node.path("scopes").isArray()) {
            node.path("scopes").forEach(item -> scopes.add(item.asString("")));
        }
        return new AsyncApiSecurityRequirement(
            node.path("scheme").asString(""),
            node.path("type").asString(""),
            scopes);
    }

    private static String requireText(String value, String label) {
        String text = Objects.requireNonNull(value, label + " must not be null").trim();
        if (text.isEmpty() || text.length() > 256 || text.codePoints().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("invalid " + label);
        }
        return text;
    }
}
