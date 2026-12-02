package org.pipelineframework.connector.graphql;

import java.util.Map;
import java.util.Objects;

import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

final class GraphQlJsonObjects {
    static final int MAX_JSON_LENGTH = 1_048_576;
    private static final ObjectMapper MAPPER = JsonMapper.builder()
        .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
        .build();
    private static final TypeReference<Map<String, Object>> OBJECT = new TypeReference<>() { };

    private GraphQlJsonObjects() {
    }

    static String normalize(String value, String label) {
        String json = Objects.requireNonNull(value, label + " must not be null").trim();
        if (json.length() > MAX_JSON_LENGTH) {
            throw new IllegalArgumentException(label + " must not exceed " + MAX_JSON_LENGTH + " characters");
        }
        try {
            Map<String, Object> object = MAPPER.readValue(json, OBJECT);
            if (object == null) throw new IllegalArgumentException(label + " must be a JSON object");
            return MAPPER.writeValueAsString(object);
        } catch (JacksonException exception) {
            throw new IllegalArgumentException(label + " must be a JSON object", exception);
        }
    }

}
