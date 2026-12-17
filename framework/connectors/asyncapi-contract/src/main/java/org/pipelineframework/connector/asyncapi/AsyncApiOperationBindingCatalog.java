package org.pipelineframework.connector.asyncapi;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Compiler-emitted runtime catalog of resolved AsyncAPI canonical-to-wire representation bindings. */
public record AsyncApiOperationBindingCatalog(List<AsyncApiOperationRepresentationBinding> bindings) {
    public static final String RESOURCE_PATH = "META-INF/pipeline/asyncapi-operation-bindings.json";
    public static final int SCHEMA_VERSION = 1;

    public AsyncApiOperationBindingCatalog {
        Objects.requireNonNull(bindings, "AsyncAPI representation bindings must not be null");
        Map<String, AsyncApiOperationRepresentationBinding> unique = new LinkedHashMap<>();
        bindings.stream().sorted(Comparator.comparing(AsyncApiOperationRepresentationBinding::mappingKey))
            .forEach(binding -> {
                if (unique.putIfAbsent(binding.mappingKey(), binding) != null) {
                    throw new IllegalArgumentException("duplicate AsyncAPI representation binding: " + binding.mappingKey());
                }
            });
        bindings = List.copyOf(unique.values());
    }

    public Optional<AsyncApiOperationRepresentationBinding> find(String mappingKey) {
        return bindings.stream().filter(binding -> binding.mappingKey().equals(mappingKey)).findFirst();
    }

    public String json() {
        ObjectNode root = JsonNodeFactory.instance.objectNode();
        root.put("schemaVersion", SCHEMA_VERSION);
        ArrayNode items = root.putArray("bindings");
        bindings.forEach(binding -> items.add(binding.toJson()));
        return AsyncApiPinnedJson.canonicalize(root) + "\n";
    }

    public static AsyncApiOperationBindingCatalog read(String json) {
        JsonNode root = AsyncApiPinnedJson.parse(json);
        if (!root.isObject() || root.path("schemaVersion").asInt(-1) != SCHEMA_VERSION
            || !root.path("bindings").isArray()) {
            throw new IllegalArgumentException("AsyncAPI binding catalog must be schemaVersion 1 with a bindings array");
        }
        List<AsyncApiOperationRepresentationBinding> items = new ArrayList<>();
        root.path("bindings").forEach(entry -> items.add(AsyncApiOperationRepresentationBinding.fromJson(entry)));
        return new AsyncApiOperationBindingCatalog(items);
    }

    public static AsyncApiOperationBindingCatalog load(ClassLoader classLoader) {
        Objects.requireNonNull(classLoader, "classLoader must not be null");
        try {
            Map<String, AsyncApiOperationRepresentationBinding> merged = new LinkedHashMap<>();
            Enumeration<URL> resources = classLoader.getResources(RESOURCE_PATH);
            while (resources.hasMoreElements()) {
                URL resource = resources.nextElement();
                try (InputStream stream = resource.openStream()) {
                    byte[] bytes = stream.readNBytes(AsyncApiPinnedJson.MAX_RESOURCE_BYTES + 1);
                    if (bytes.length > AsyncApiPinnedJson.MAX_RESOURCE_BYTES) {
                        throw new IllegalStateException("AsyncAPI binding catalog exceeds maximum size: " + resource);
                    }
                    AsyncApiOperationBindingCatalog parsed = read(new String(bytes, StandardCharsets.UTF_8));
                    for (AsyncApiOperationRepresentationBinding binding : parsed.bindings()) {
                        AsyncApiOperationRepresentationBinding existing = merged.putIfAbsent(binding.mappingKey(), binding);
                        if (existing != null && !existing.equals(binding)) {
                            throw new IllegalStateException("conflicting AsyncAPI binding for " + binding.mappingKey());
                        }
                    }
                }
            }
            return new AsyncApiOperationBindingCatalog(List.copyOf(merged.values()));
        } catch (IOException failure) {
            throw new IllegalStateException("unable to load AsyncAPI binding catalog", failure);
        }
    }
}
