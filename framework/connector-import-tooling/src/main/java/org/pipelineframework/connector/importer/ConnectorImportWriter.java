package org.pipelineframework.connector.importer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

import org.pipelineframework.connector.ConnectorProviderArtifactDescriptor;
import org.pipelineframework.connector.ConnectorProviderArtifacts;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ConnectorProviderManifest;
import org.pipelineframework.connector.ConnectorProviderManifestLoader;
import org.pipelineframework.connector.ConnectorProviderManifestReader;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

/** Replaces one import-owned provider and merges shared manifest and provenance deterministically. */
public final class ConnectorImportWriter {
    public static final String PROVENANCE_RESOURCE_PATH = "META-INF/pipeline/connector-operation-provenance.json";
    private static final ObjectMapper JSON = JsonMapper.builder()
        .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
        .build();

    private ConnectorImportWriter() {
    }

    public static void write(
        Path root,
        ConnectorProviderArtifactDescriptor replacement,
        Collection<ConnectorImportResource> resources
    ) throws IOException {
        Path checkedRoot = Objects.requireNonNull(root, "Connector import output root must not be null")
            .toAbsolutePath().normalize();
        ConnectorProviderArtifactDescriptor checkedReplacement = Objects.requireNonNull(replacement,
            "Connector import provider must not be null");
        Map<String, String> contentByPath = resources(resources);
        if (contentByPath.containsKey(ConnectorProviderManifestLoader.RESOURCE_PATH)) {
            throw new IllegalArgumentException("Connector import resources must not replace the provider manifest directly");
        }
        if (contentByPath.containsKey(PROVENANCE_RESOURCE_PATH)) {
            Path provenancePath = checkedRoot.resolve(PROVENANCE_RESOURCE_PATH);
            String merged = mergeProvenance(
                provenancePath,
                checkedReplacement.provider().id().value(),
                contentByPath.get(PROVENANCE_RESOURCE_PATH));
            contentByPath.put(PROVENANCE_RESOURCE_PATH, merged);
        }
        Path manifestPath = checkedRoot.resolve(ConnectorProviderManifestLoader.RESOURCE_PATH);
        ConnectorProviderManifest manifest = replace(manifestPath, checkedReplacement);
        contentByPath.put(ConnectorProviderManifestLoader.RESOURCE_PATH, ConnectorProviderArtifacts.json(manifest));
        writeStaged(checkedRoot, contentByPath);
    }

    static String mergeProvenance(Path existingPath, String owningProvider, String incomingContent) throws IOException {
        if (!Files.isRegularFile(existingPath)) {
            return incomingContent;
        }
        JsonNode incoming = parseProvenance(incomingContent, "incoming connector provenance");
        JsonNode existing = parseProvenance(Files.readString(existingPath, StandardCharsets.UTF_8),
            "existing connector provenance");
        Map<String, JsonNode> mergedByKey = new TreeMap<>();
        collectImports(existing, mergedByKey, owningProvider, true);
        collectImports(incoming, mergedByKey, owningProvider, false);
        ObjectNode root = JSON.createObjectNode();
        root.put("schemaVersion", 1);
        ArrayNode imports = root.putArray("imports");
        mergedByKey.values().forEach(entry -> imports.add(sorted(entry)));
        try {
            return JSON.writeValueAsString(sorted(root)) + "\n";
        } catch (JacksonException failure) {
            throw new IllegalArgumentException("unable to serialize merged connector operation provenance", failure);
        }
    }

    private static JsonNode parseProvenance(String content, String label) {
        try {
            JsonNode node = JSON.readTree(content);
            if (node == null || !node.isObject() || node.path("schemaVersion").asInt(-1) != 1
                || !node.path("imports").isArray()) {
                throw new IllegalArgumentException(label + " must be a schemaVersion 1 provenance document");
            }
            return node;
        } catch (JacksonException failure) {
            throw new IllegalArgumentException(label + " is not valid JSON", failure);
        }
    }

    private static void collectImports(
        JsonNode document,
        Map<String, JsonNode> target,
        String owningProvider,
        boolean skipOwningProvider
    ) {
        for (JsonNode entry : document.path("imports")) {
            if (!entry.isObject()) {
                throw new IllegalArgumentException("connector provenance imports entries must be objects");
            }
            String provider = entry.path("provider").asString("").trim();
            String importId = entry.path("importId").asString("").trim();
            if (provider.isEmpty() || importId.isEmpty()) {
                throw new IllegalArgumentException("connector provenance entry requires provider and importId");
            }
            if (skipOwningProvider && provider.equals(owningProvider)) {
                continue;
            }
            if (!skipOwningProvider && !provider.equals(owningProvider)) {
                throw new IllegalArgumentException(
                    "incoming connector provenance entry belongs to provider '" + provider
                        + "' instead of '" + owningProvider + "'");
            }
            String key = provider + ":" + importId;
            if (target.putIfAbsent(key, entry) != null) {
                throw new IllegalArgumentException("duplicate connector provenance entry: " + key);
            }
        }
    }

    private static JsonNode sorted(JsonNode value) {
        if (value.isObject()) {
            ObjectNode result = JSON.createObjectNode();
            TreeMap<String, JsonNode> fields = new TreeMap<>();
            value.properties().forEach(entry -> fields.put(entry.getKey(), entry.getValue()));
            fields.forEach((name, child) -> result.set(name, sorted(child)));
            return result;
        }
        if (value.isArray()) {
            ArrayNode result = JSON.createArrayNode();
            value.forEach(child -> result.add(sorted(child)));
            return result;
        }
        return value.deepCopy();
    }

    private static ConnectorProviderManifest replace(
        Path manifestPath,
        ConnectorProviderArtifactDescriptor replacement
    ) throws IOException {
        List<ConnectorProviderArtifactDescriptor> providers = new ArrayList<>();
        if (Files.isRegularFile(manifestPath)) {
            try (var input = Files.newInputStream(manifestPath)) {
                providers.addAll(ConnectorProviderManifestReader.read(input).providers());
            }
        }
        Set<ConnectorProviderId> identities = new java.util.HashSet<>();
        for (ConnectorProviderArtifactDescriptor provider : providers) {
            if (!identities.add(provider.provider().id())) {
                throw new IllegalArgumentException(
                    "existing Connector provider manifest contains duplicate provider '"
                        + provider.provider().id().value() + "'");
            }
        }
        providers.removeIf(provider -> provider.provider().id().equals(replacement.provider().id()));
        providers.add(replacement);
        providers.sort(Comparator.comparing(provider -> provider.provider().id()));
        return ConnectorProviderArtifacts.manifestFromArtifacts(providers);
    }

    private static Map<String, String> resources(Collection<ConnectorImportResource> resources) {
        Objects.requireNonNull(resources, "Connector import resources must not be null");
        Map<String, String> result = new LinkedHashMap<>();
        resources.stream().map(resource -> Objects.requireNonNull(resource,
            "Connector import resource must not be null")).sorted(Comparator.comparing(ConnectorImportResource::path))
            .forEach(resource -> {
                if (result.putIfAbsent(resource.path(), resource.content()) != null) {
                    throw new IllegalArgumentException("duplicate Connector import resource '" + resource.path() + "'");
                }
            });
        return result;
    }

    private static void writeStaged(Path root, Map<String, String> contentByPath) throws IOException {
        Map<Path, Path> staged = new LinkedHashMap<>();
        try {
            for (Map.Entry<String, String> entry : contentByPath.entrySet()) {
                Path target = root.resolve(entry.getKey()).normalize();
                if (!target.startsWith(root)) {
                    throw new IllegalArgumentException("Connector import resource escapes its output root");
                }
                Files.createDirectories(target.getParent());
                Path temporary = Files.createTempFile(target.getParent(), target.getFileName().toString(), ".tmp");
                Files.writeString(temporary, entry.getValue(), StandardCharsets.UTF_8);
                staged.put(target, temporary);
            }
            Path manifest = root.resolve(ConnectorProviderManifestLoader.RESOURCE_PATH);
            for (Map.Entry<Path, Path> entry : staged.entrySet()) {
                if (!entry.getKey().equals(manifest)) {
                    move(entry.getValue(), entry.getKey());
                }
            }
            Map.Entry<Path, Path> manifestEntry = staged.entrySet().stream()
                .filter(entry -> entry.getKey().equals(manifest)).findFirst().orElseThrow();
            move(manifestEntry.getValue(), manifestEntry.getKey());
        } finally {
            for (Path temporary : staged.values()) {
                Files.deleteIfExists(temporary);
            }
        }
    }

    private static void move(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException ignored) {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }
}
