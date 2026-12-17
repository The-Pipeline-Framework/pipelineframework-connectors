package org.pipelineframework.connector.asyncapi;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Normalized bounded JSON Schema subset retained without its source AsyncAPI document. */
public final class AsyncApiWireSchema {
    private final String canonicalJson;
    private final String sha256;
    private final JsonNode parsed;
    private final Map<String, Pattern> patterns;

    public AsyncApiWireSchema(String canonicalJson) {
        this(normalize(canonicalJson), Optional.empty());
    }

    public AsyncApiWireSchema(String canonicalJson, String sha256) {
        this(normalize(canonicalJson), Optional.of(requireText(sha256, "wire schema fingerprint")));
    }

    private AsyncApiWireSchema(Normalized normalized, Optional<String> suppliedFingerprint) {
        this.canonicalJson = normalized.canonicalJson();
        this.sha256 = AsyncApiPinnedJson.sha256(canonicalJson);
        suppliedFingerprint.ifPresent(value -> {
            if (!this.sha256.equals(value)) {
                throw new IllegalArgumentException("AsyncAPI wire schema fingerprint mismatch");
            }
        });
        this.parsed = normalized.parsed();
        this.patterns = compilePatterns(parsed);
    }

    public String canonicalJson() {
        return canonicalJson;
    }

    public String sha256() {
        return sha256;
    }

    /** Returns an isolated tree so callers cannot mutate the release-pinned schema. */
    public JsonNode node() {
        return parsed.deepCopy();
    }

    /** Authorable message shape; the complete pin remains authoritative after runtime injection. */
    public AsyncApiWireSchema withoutRuntimeSuppliedPaths(List<String> pointers) {
        JsonNode copy = node();
        for (String pointer : pointers) {
            if (!pointer.startsWith("/") || pointer.matches(".*~(?![01]).*")) {
                throw new IllegalArgumentException("runtime-supplied field must use a JSON Pointer");
            }
            List<String> fields = Arrays.stream(pointer.substring(1).split("/", -1))
                .map(field -> field.replace("~1", "/").replace("~0", "~")).toList();
            removeRuntimeField(copy, fields, 0);
        }
        return new AsyncApiWireSchema(AsyncApiPinnedJson.canonicalize(copy));
    }

    private boolean removeRuntimeField(JsonNode schema, List<String> fields, int index) {
        if (!(schema instanceof ObjectNode object)
            || !"object".equals(schema.path("type").asString(""))
            || !(schema.path("properties") instanceof ObjectNode properties)) {
            throw new IllegalArgumentException("runtime-supplied field must traverse object schemas");
        }
        String field = fields.get(index);
        if (!properties.has(field)) {
            throw new IllegalArgumentException("runtime-supplied field is not declared: " + field);
        }
        if (index == fields.size() - 1 || removeRuntimeField(properties.get(field), fields, index + 1)) {
            properties.remove(field);
            if (object.path("required") instanceof ArrayNode required) {
                var remaining = JsonNodeFactory.instance.arrayNode();
                required.forEach(value -> {
                    if (!field.equals(value.asString(""))) remaining.add(value);
                });
                object.set("required", remaining);
            }
            for (String bound : List.of("minProperties", "maxProperties")) {
                if (object.has(bound)) {
                    var adjusted = object.get(bound).bigIntegerValue().subtract(BigInteger.ONE);
                    if (bound.equals("maxProperties") && adjusted.signum() < 0) {
                        throw new IllegalArgumentException("runtime-supplied field exceeds object property limit");
                    }
                    object.put(bound, adjusted.max(BigInteger.ZERO));
                }
            }
        }
        return properties.isEmpty() && object.has("additionalProperties")
            && object.path("additionalProperties").isBoolean() && !object.path("additionalProperties").booleanValue();
    }

    boolean matchesPattern(String expression, String value) {
        Pattern pattern = patterns.get(expression);
        if (pattern == null) {
            throw new IllegalStateException("pinned AsyncAPI schema pattern was not compiled: " + expression);
        }
        return pattern.matcher(value).find();
    }

    private static Normalized normalize(String value) {
        JsonNode parsed = AsyncApiPinnedJson.parse(requireText(value, "wire schema"));
        if (!parsed.isObject() && !parsed.isBoolean()) {
            throw new IllegalArgumentException("wire schema must be a JSON Schema object or boolean");
        }
        return new Normalized(AsyncApiPinnedJson.canonicalize(parsed), parsed.deepCopy());
    }

    private static Map<String, Pattern> compilePatterns(JsonNode schema) {
        Map<String, Pattern> result = new LinkedHashMap<>();
        collectPatterns(schema, result);
        return Map.copyOf(result);
    }

    private static void collectPatterns(JsonNode node, Map<String, Pattern> target) {
        if (node.isObject()) {
            JsonNode pattern = node.path("pattern");
            if (pattern.isString()) {
                target.computeIfAbsent(pattern.textValue(), AsyncApiWireSchema::compilePattern);
            }
            node.values().forEach(child -> collectPatterns(child, target));
        } else if (node.isArray()) {
            node.values().forEach(child -> collectPatterns(child, target));
        }
    }

    private static Pattern compilePattern(String expression) {
        try {
            return Pattern.compile(expression);
        } catch (PatternSyntaxException invalidPin) {
            throw new IllegalArgumentException("pinned AsyncAPI schema contains an invalid pattern", invalidPin);
        }
    }

    private static String requireText(String value, String subject) {
        String result = Objects.requireNonNull(value, subject + " must not be null").trim();
        if (result.isEmpty()) throw new IllegalArgumentException(subject + " must not be blank");
        return result;
    }

    @Override
    public boolean equals(Object candidate) {
        return candidate instanceof AsyncApiWireSchema other
            && canonicalJson.equals(other.canonicalJson) && sha256.equals(other.sha256);
    }

    @Override
    public int hashCode() {
        return Objects.hash(canonicalJson, sha256);
    }

    @Override
    public String toString() {
        return "AsyncApiWireSchema[canonicalJson=" + canonicalJson + ", sha256=" + sha256 + "]";
    }

    private record Normalized(String canonicalJson, JsonNode parsed) {
    }
}
