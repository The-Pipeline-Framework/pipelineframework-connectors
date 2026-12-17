package org.pipelineframework.connector.asyncapi;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/** Bounded deterministic option language for AsyncAPI representation mappings. */
public record AsyncApiRepresentationMappingOptions(
    Map<String, String> fields,
    Map<String, JsonNode> constants,
    Map<String, Map<String, String>> enums,
    Map<String, String> jsonObjects,
    List<CollectionMapping> collections,
    Optional<DiscriminatorMapping> discriminator
) {
    private static final ObjectMapper JSON = JsonMapper.builder().build();

    public AsyncApiRepresentationMappingOptions {
        fields = paths(fields, "AsyncAPI field mapping");
        constants = constants(constants);
        enums = enums(enums);
        jsonObjects = paths(jsonObjects, "AsyncAPI nominal JSON-object mapping");
        collections = List.copyOf(Objects.requireNonNull(collections,
            "AsyncAPI collection mappings must not be null"));
        if (collections.size() > 32) throw new IllegalArgumentException("AsyncAPI collection mappings exceed limit");
        discriminator = Objects.requireNonNull(discriminator, "AsyncAPI discriminator mapping must not be null");
        if (fields.isEmpty() && hasRenamedSupplementalPath(jsonObjects, collections, discriminator)) {
            throw new IllegalArgumentException(
                "renamed AsyncAPI collection, JSON-object, or discriminator mappings require explicit field mappings");
        }
    }

    public static AsyncApiRepresentationMappingOptions empty() {
        return new AsyncApiRepresentationMappingOptions(Map.of(), Map.of(), Map.of(), Map.of(), List.of(), Optional.empty());
    }

    public static AsyncApiRepresentationMappingOptions from(Map<String, Object> source) {
        Objects.requireNonNull(source, "AsyncAPI representation options must not be null");
        JsonNode root = JSON.valueToTree(source);
        if (!root.isObject()) throw new IllegalArgumentException("AsyncAPI representation options must be an object");
        root.propertyNames().forEach(field -> {
            if (!List.of("fields", "constants", "enums", "jsonObjects", "collections", "discriminator").contains(field)) {
                throw new IllegalArgumentException("unsupported AsyncAPI representation option '" + field + "'");
            }
        });
        Map<String, String> fields = stringMap(root.path("fields"), "AsyncAPI field mappings");
        Map<String, JsonNode> constants = new LinkedHashMap<>();
        if (!root.path("constants").isMissingNode()) {
            requireObject(root.path("constants"), "AsyncAPI constants").properties().forEach(entry -> {
                if (!entry.getValue().isValueNode()) {
                    throw new IllegalArgumentException("AsyncAPI mapping constants must be JSON scalar values");
                }
                constants.put(path(entry.getKey(), "AsyncAPI constant target"), entry.getValue().deepCopy());
            });
        }
        Map<String, Map<String, String>> enums = new LinkedHashMap<>();
        if (!root.path("enums").isMissingNode()) {
            requireObject(root.path("enums"), "AsyncAPI enum mappings").properties().forEach(entry ->
                enums.put(path(entry.getKey(), "AsyncAPI enum path"),
                    stringMap(entry.getValue(), "AsyncAPI enum translation")));
        }
        Map<String, String> jsonObjects = stringMap(root.path("jsonObjects"), "AsyncAPI nominal JSON-object mappings");
        List<CollectionMapping> collections = new ArrayList<>();
        if (!root.path("collections").isMissingNode()) {
            JsonNode array = root.path("collections");
            if (!array.isArray()) throw new IllegalArgumentException("AsyncAPI collection mappings must be an array");
            array.forEach(node -> {
                requireObject(node, "AsyncAPI collection mapping");
                node.propertyNames().forEach(field -> {
                    if (!List.of("canonicalPath", "wirePath", "fields").contains(field)) {
                        throw new IllegalArgumentException("unsupported AsyncAPI collection mapping field '" + field + "'");
                    }
                });
                collections.add(new CollectionMapping(required(node, "canonicalPath"), required(node, "wirePath"),
                    stringMap(node.path("fields"), "AsyncAPI collection field mappings")));
            });
        }
        Optional<DiscriminatorMapping> discriminator = Optional.empty();
        if (!root.path("discriminator").isMissingNode()) {
            JsonNode node = requireObject(root.path("discriminator"), "AsyncAPI discriminator mapping");
            node.propertyNames().forEach(field -> {
                if (!List.of("canonicalPath", "wirePath", "values").contains(field)) {
                    throw new IllegalArgumentException("unsupported AsyncAPI discriminator mapping field '" + field + "'");
                }
            });
            discriminator = Optional.of(new DiscriminatorMapping(required(node, "canonicalPath"),
                required(node, "wirePath"), stringMap(node.path("values"), "AsyncAPI discriminator values")));
        }
        return new AsyncApiRepresentationMappingOptions(fields, constants, enums, jsonObjects, collections, discriminator);
    }

    public record CollectionMapping(String canonicalPath, String wirePath, Map<String, String> fields) {
        public CollectionMapping {
            canonicalPath = path(canonicalPath, "AsyncAPI collection canonical path");
            wirePath = path(wirePath, "AsyncAPI collection wire path");
            fields = paths(fields, "AsyncAPI collection field mapping");
        }
    }

    public record DiscriminatorMapping(String canonicalPath, String wirePath, Map<String, String> values) {
        public DiscriminatorMapping {
            canonicalPath = path(canonicalPath, "AsyncAPI discriminator canonical path");
            wirePath = path(wirePath, "AsyncAPI discriminator wire path");
            values = translation(values, "AsyncAPI discriminator values");
        }
    }

    private static Map<String, String> paths(Map<String, String> source, String subject) {
        Objects.requireNonNull(source, subject + " must not be null");
        if (source.size() > 256) throw new IllegalArgumentException(subject + " exceeds limit");
        Map<String, String> result = new LinkedHashMap<>();
        source.forEach((canonical, wire) -> putOneToOne(result,
            path(canonical, subject + " canonical path"), path(wire, subject + " wire path"), subject));
        return Collections.unmodifiableMap(result);
    }

    private static boolean hasRenamedSupplementalPath(
        Map<String, String> jsonObjects,
        List<CollectionMapping> collections,
        Optional<DiscriminatorMapping> discriminator
    ) {
        return jsonObjects.entrySet().stream().anyMatch(entry -> !entry.getKey().equals(entry.getValue()))
            || collections.stream().anyMatch(mapping -> !mapping.canonicalPath().equals(mapping.wirePath()))
            || discriminator.filter(mapping -> !mapping.canonicalPath().equals(mapping.wirePath())).isPresent();
    }

    private static Map<String, JsonNode> constants(Map<String, JsonNode> source) {
        Objects.requireNonNull(source, "AsyncAPI mapping constants must not be null");
        if (source.size() > 128) throw new IllegalArgumentException("AsyncAPI mapping constants exceed limit");
        Map<String, JsonNode> result = new LinkedHashMap<>();
        source.forEach((target, value) -> {
            JsonNode scalar = Objects.requireNonNull(value, "AsyncAPI mapping constant must not be null");
            if (!scalar.isValueNode()) throw new IllegalArgumentException("AsyncAPI mapping constants must be scalar");
            result.put(path(target, "AsyncAPI constant target"), scalar.deepCopy());
        });
        return Collections.unmodifiableMap(result);
    }

    private static Map<String, Map<String, String>> enums(Map<String, Map<String, String>> source) {
        Objects.requireNonNull(source, "AsyncAPI enum mappings must not be null");
        Map<String, Map<String, String>> result = new LinkedHashMap<>();
        source.forEach((path, values) -> result.put(
            AsyncApiRepresentationMappingOptions.path(path, "AsyncAPI enum path"), translation(values, "AsyncAPI enum values")));
        return Collections.unmodifiableMap(result);
    }

    private static Map<String, String> translation(Map<String, String> source, String subject) {
        Objects.requireNonNull(source, subject + " must not be null");
        if (source.isEmpty() || source.size() > 128 || source.values().stream().distinct().count() != source.size()) {
            throw new IllegalArgumentException(subject + " must be a bounded one-to-one translation");
        }
        Map<String, String> result = new LinkedHashMap<>();
        source.forEach((left, right) -> putOneToOne(result,
            text(left, subject + " source"), text(right, subject + " target"), subject));
        return Collections.unmodifiableMap(result);
    }

    private static void putOneToOne(Map<String, String> result, String source, String target, String subject) {
        if (result.containsKey(source) || result.containsValue(target)) {
            throw new IllegalArgumentException(subject + " must remain one-to-one after normalisation");
        }
        result.put(source, target);
    }

    private static Map<String, String> stringMap(JsonNode value, String subject) {
        if (value.isMissingNode()) return Map.of();
        requireObject(value, subject);
        Map<String, String> result = new LinkedHashMap<>();
        value.properties().forEach(entry -> {
            if (!entry.getValue().isString()) throw new IllegalArgumentException(subject + " values must be strings");
            result.put(entry.getKey(), entry.getValue().textValue());
        });
        return result;
    }

    private static JsonNode requireObject(JsonNode value, String subject) {
        if (!value.isObject()) throw new IllegalArgumentException(subject + " must be an object");
        return value;
    }

    private static String required(JsonNode value, String field) {
        JsonNode item = value.path(field);
        if (!item.isString() || item.textValue().isBlank()) {
            throw new IllegalArgumentException("AsyncAPI representation option '" + field + "' is required");
        }
        return item.textValue();
    }

    static String path(String value, String subject) {
        String result = text(value, subject);
        if (!result.matches("[A-Za-z][A-Za-z0-9_]*(?:\\.[A-Za-z][A-Za-z0-9_]*)*")) {
            throw new IllegalArgumentException(subject + " must traverse named record fields only: " + result);
        }
        return result;
    }

    private static String text(String value, String subject) {
        String result = Objects.requireNonNull(value, subject + " must not be null").trim();
        if (result.isEmpty()) throw new IllegalArgumentException(subject + " must not be blank");
        return result;
    }
}
