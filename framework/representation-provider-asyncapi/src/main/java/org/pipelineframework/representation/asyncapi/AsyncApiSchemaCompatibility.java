package org.pipelineframework.representation.asyncapi;

import java.util.List;
import java.util.Set;

import org.pipelineframework.connector.asyncapi.AsyncApiPinnedJson;
import org.pipelineframework.connector.asyncapi.AsyncApiRepresentationMappingOptions;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/** Deterministic structural validation for the bounded AsyncAPI mapping option language. */
final class AsyncApiSchemaCompatibility {
    private static final Set<String> SCHEMA_MAP_KEYWORDS = Set.of(
        "properties", "patternProperties", "$defs", "definitions", "dependentSchemas");
    private static final Set<String> LITERAL_VALUE_KEYWORDS = Set.of("const", "enum");

    private AsyncApiSchemaCompatibility() {
    }

    static boolean equivalent(String canonicalSchema, String wireSchema) {
        return normalized(canonicalSchema).equals(normalized(wireSchema));
    }

    static void validate(
        String canonicalSchema,
        String wireSchema,
        AsyncApiRepresentationMappingOptions options
    ) {
        JsonNode canonical = AsyncApiPinnedJson.parse(canonicalSchema);
        JsonNode wire = AsyncApiPinnedJson.parse(wireSchema);
        options.fields().forEach((canonicalPath, wirePath) -> compatible(
            at(canonical, canonicalPath), at(wire, wirePath), canonicalPath + " -> " + wirePath));
        options.constants().forEach((wirePath, value) -> scalarCompatible(at(wire, wirePath), value, wirePath));
        options.enums().forEach((canonicalPath, values) -> {
            String wirePath = options.fields().getOrDefault(canonicalPath, canonicalPath);
            requireType(at(canonical, canonicalPath), "string", canonicalPath);
            requireType(at(wire, wirePath), "string", wirePath);
        });
        options.jsonObjects().forEach((canonicalPath, wirePath) -> {
            requireType(at(canonical, canonicalPath), "string", canonicalPath);
            requireType(at(wire, wirePath), "object", wirePath);
        });
        options.collections().forEach(collection -> {
            JsonNode canonicalItems = items(at(canonical, collection.canonicalPath()), collection.canonicalPath());
            JsonNode wireItems = items(at(wire, collection.wirePath()), collection.wirePath());
            collection.fields().forEach((canonicalPath, wirePath) -> compatible(
                at(canonicalItems, canonicalPath), at(wireItems, wirePath),
                collection.canonicalPath() + "." + canonicalPath + " -> "
                    + collection.wirePath() + "." + wirePath));
        });
        options.discriminator().ifPresent(discriminator -> {
            requireType(at(canonical, discriminator.canonicalPath()), "string", discriminator.canonicalPath());
            requireType(at(wire, discriminator.wirePath()), "string", discriminator.wirePath());
        });
    }

    private static JsonNode normalized(String value) {
        JsonNode node = AsyncApiPinnedJson.parse(value).deepCopy();
        removeAnnotations(node);
        return node;
    }

    private static void removeAnnotations(JsonNode node) {
        if (node.isObject()) {
            ObjectNode object = (ObjectNode) node;
            object.remove(List.of("$schema", "title", "description", "examples"));
            object.properties().forEach(entry -> {
                String keyword = entry.getKey();
                JsonNode child = entry.getValue();
                if (LITERAL_VALUE_KEYWORDS.contains(keyword)) {
                    return;
                }
                if (SCHEMA_MAP_KEYWORDS.contains(keyword) && child.isObject()) {
                    child.values().forEach(AsyncApiSchemaCompatibility::removeAnnotations);
                } else {
                    removeAnnotations(child);
                }
            });
        } else if (node.isArray()) {
            node.values().forEach(AsyncApiSchemaCompatibility::removeAnnotations);
        }
    }

    private static JsonNode at(JsonNode schema, String path) {
        JsonNode current = schema;
        for (String field : path.split("\\.")) {
            JsonNode properties = current.path("properties");
            if (!properties.isObject() || !properties.has(field)) {
                throw new IllegalArgumentException("AsyncAPI mapping path is absent from normalized schema: " + path);
            }
            current = properties.get(field);
        }
        return current;
    }

    private static JsonNode items(JsonNode schema, String path) {
        requireType(schema, "array", path);
        JsonNode items = schema.path("items");
        if (!items.isObject()) {
            throw new IllegalArgumentException("AsyncAPI collection path has no bounded item schema: " + path);
        }
        return items;
    }

    private static void compatible(JsonNode canonical, JsonNode wire, String subject) {
        String canonicalType = canonical.path("type").asString("");
        String wireType = wire.path("type").asString("");
        if (canonicalType.isBlank() || !canonicalType.equals(wireType)) {
            throw new IllegalArgumentException("AsyncAPI mapping path types disagree for " + subject
                + ": " + canonicalType + " vs " + wireType);
        }
    }

    private static void scalarCompatible(JsonNode schema, JsonNode value, String path) {
        String expected = schema.path("type").asString("");
        boolean matches = switch (expected) {
            case "string" -> value.isString();
            case "integer" -> value.isIntegralNumber()
                || (value.isNumber() && value.decimalValue().stripTrailingZeros().scale() <= 0);
            case "number" -> value.isNumber();
            case "boolean" -> value.isBoolean();
            case "null" -> value.isNull();
            default -> false;
        };
        if (!matches) throw new IllegalArgumentException("AsyncAPI mapping constant disagrees with wire schema at " + path);
    }

    private static void requireType(JsonNode schema, String expected, String path) {
        if (!expected.equals(schema.path("type").asString(""))) {
            throw new IllegalArgumentException("AsyncAPI mapping path '" + path + "' must have type " + expected);
        }
    }
}
