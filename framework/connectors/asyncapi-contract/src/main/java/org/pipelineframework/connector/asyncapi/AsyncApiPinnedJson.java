package org.pipelineframework.connector.asyncapi;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.TreeMap;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

/** Canonical JSON and digest support for release-pinned AsyncAPI metadata. */
public final class AsyncApiPinnedJson {
    public static final int MAX_RESOURCE_BYTES = 4 * 1024 * 1024;
    private static final ObjectMapper JSON = JsonMapper.builder()
        .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
        .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
        .build();

    private AsyncApiPinnedJson() {
    }

    public static JsonNode parse(String value) {
        try {
            return JSON.readTree(value);
        } catch (JacksonException failure) {
            throw new IllegalArgumentException("invalid pinned AsyncAPI JSON", failure);
        }
    }

    public static String canonicalize(JsonNode value) {
        try {
            return JSON.writeValueAsString(sorted(value));
        } catch (JacksonException failure) {
            throw new IllegalArgumentException("unable to canonicalize pinned AsyncAPI JSON", failure);
        }
    }

    private static JsonNode sorted(JsonNode value) {
        if (value.isObject()) {
            var result = JSON.createObjectNode();
            TreeMap<String, JsonNode> fields = new TreeMap<>();
            value.properties().forEach(entry -> fields.put(entry.getKey(), entry.getValue()));
            fields.forEach((name, child) -> result.set(name, sorted(child)));
            return result;
        }
        if (value.isArray()) {
            var result = JSON.createArrayNode();
            value.forEach(child -> result.add(sorted(child)));
            return result;
        }
        return value.deepCopy();
    }

    public static String sha256(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
    }
}
