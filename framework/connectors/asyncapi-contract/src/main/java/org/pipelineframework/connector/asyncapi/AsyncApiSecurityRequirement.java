package org.pipelineframework.connector.asyncapi;

import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** One selected AsyncAPI 3.0 security scheme compatibility requirement; carries no credentials. */
public record AsyncApiSecurityRequirement(
    String scheme,
    String type,
    List<String> scopes,
    Optional<String> in,
    Optional<String> name
) {
    private static final Set<String> HTTP_API_KEY_LOCATIONS = Set.of("header", "query", "cookie");

    public AsyncApiSecurityRequirement(String scheme, String type, List<String> scopes) {
        this(scheme, type, scopes, Optional.empty(), Optional.empty());
    }

    public AsyncApiSecurityRequirement {
        scheme = requireText(scheme, "AsyncAPI security scheme");
        type = requireText(type, "AsyncAPI security type");
        scopes = List.copyOf(Objects.requireNonNull(scopes, "AsyncAPI security scopes must not be null"));
        for (String scope : scopes) {
            requireText(scope, "AsyncAPI security scope");
        }
        in = Objects.requireNonNull(in, "AsyncAPI security in must not be null")
            .map(v -> requireText(v, "AsyncAPI security in").toLowerCase(Locale.ROOT));
        name = Objects.requireNonNull(name, "AsyncAPI security name must not be null")
            .map(v -> requireText(v, "AsyncAPI security name"));
        if (in.isPresent() != name.isPresent()) {
            throw new IllegalArgumentException("AsyncAPI security requirement must declare both 'in' and 'name' together");
        }
        in.ifPresent(location -> {
            if (!HTTP_API_KEY_LOCATIONS.contains(location)) {
                throw new IllegalArgumentException("unsupported AsyncAPI HTTP security location: " + location);
            }
        });
    }

    public ObjectNode toJson() {
        ObjectNode node = JsonNodeFactory.instance.objectNode();
        node.put("scheme", scheme);
        node.put("type", type);
        ArrayNode scopeNodes = node.putArray("scopes");
        scopes.forEach(scopeNodes::add);
        in.ifPresent(value -> node.put("in", value));
        name.ifPresent(value -> node.put("name", value));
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
            scopes,
            AsyncApiChannelBindingPin.optionalString(node, "in"),
            AsyncApiChannelBindingPin.optionalString(node, "name"));
    }

    private static String requireText(String value, String label) {
        String text = Objects.requireNonNull(value, label + " must not be null").trim();
        if (text.isEmpty() || text.length() > 256 || text.codePoints().anyMatch(Character::isISOControl)) {
            throw new IllegalArgumentException("invalid " + label);
        }
        return text;
    }
}
