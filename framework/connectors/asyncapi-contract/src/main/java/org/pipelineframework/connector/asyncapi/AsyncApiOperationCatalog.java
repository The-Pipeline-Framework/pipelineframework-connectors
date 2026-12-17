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

import org.pipelineframework.connector.ConnectorOperationDescriptor;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ConnectorProviderManifestCatalog;
import org.pipelineframework.connector.ConnectorProviderManifestLoader;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/** Immutable catalog of release-pinned AsyncAPI 3.0 operations loaded from META-INF/pipeline/asyncapi-operations.json. */
public record AsyncApiOperationCatalog(List<AsyncApiOperationPin> operations) {
    public static final String RESOURCE_PATH = "META-INF/pipeline/asyncapi-operations.json";
    public static final int SCHEMA_VERSION = 1;
    private static final ConnectorProviderId PROVIDER_ID = ConnectorProviderId.of("asyncapi.client");

    public AsyncApiOperationCatalog {
        Objects.requireNonNull(operations, "AsyncAPI operations must not be null");
        Map<String, AsyncApiOperationPin> unique = new LinkedHashMap<>();
        operations.stream().sorted(Comparator.comparing(AsyncApiOperationPin::identity)).forEach(pin -> {
            if (unique.putIfAbsent(pin.identity(), pin) != null) {
                throw new IllegalArgumentException("duplicate AsyncAPI operation pin: " + pin.identity());
            }
        });
        operations = List.copyOf(unique.values());
    }

    public static AsyncApiOperationCatalog empty() {
        return new AsyncApiOperationCatalog(List.of());
    }

    public Optional<AsyncApiOperationPin> find(String identity) {
        return operations.stream().filter(pin -> pin.identity().equals(identity)).findFirst();
    }

    public Optional<AsyncApiOperationPin> find(String operation, int majorVersion) {
        return operations.stream()
            .filter(pin -> pin.operation().equals(operation) && pin.majorVersion() == majorVersion)
            .findFirst();
    }

    public String json() {
        ObjectNode root = JsonNodeFactory.instance.objectNode();
        root.put("schemaVersion", SCHEMA_VERSION);
        ArrayNode items = root.putArray("operations");
        operations.forEach(pin -> items.add(pin.toJson()));
        return AsyncApiPinnedJson.canonicalize(root) + "\n";
    }

    public static AsyncApiOperationCatalog read(String json) {
        JsonNode root = AsyncApiPinnedJson.parse(json);
        if (!root.isObject() || root.path("schemaVersion").asInt(-1) != SCHEMA_VERSION
            || !root.path("operations").isArray()) {
            throw new IllegalArgumentException("AsyncAPI operation catalog must be schemaVersion 1 with an operations array");
        }
        List<AsyncApiOperationPin> pins = new ArrayList<>();
        root.path("operations").forEach(entry -> pins.add(AsyncApiOperationPin.fromJson(entry)));
        return new AsyncApiOperationCatalog(pins);
    }

    public static AsyncApiOperationCatalog load(ClassLoader classLoader) {
        Objects.requireNonNull(classLoader, "classLoader must not be null");
        try {
            Map<String, AsyncApiOperationPin> merged = new LinkedHashMap<>();
            Enumeration<URL> resources = classLoader.getResources(RESOURCE_PATH);
            while (resources.hasMoreElements()) {
                URL resource = resources.nextElement();
                try (InputStream stream = resource.openStream()) {
                    byte[] bytes = stream.readNBytes(AsyncApiPinnedJson.MAX_RESOURCE_BYTES + 1);
                    if (bytes.length > AsyncApiPinnedJson.MAX_RESOURCE_BYTES) {
                        throw new IllegalStateException("AsyncAPI operation catalog exceeds maximum size: " + resource);
                    }
                    AsyncApiOperationCatalog parsed = read(new String(bytes, StandardCharsets.UTF_8));
                    for (AsyncApiOperationPin pin : parsed.operations()) {
                        AsyncApiOperationPin existing = merged.putIfAbsent(pin.identity(), pin);
                        if (existing != null && !existing.equals(pin)) {
                            throw new IllegalStateException("conflicting AsyncAPI operation pin for " + pin.identity());
                        }
                    }
                }
            }
            AsyncApiOperationCatalog catalog = new AsyncApiOperationCatalog(List.copyOf(merged.values()));
            catalog.validateCallbacks(ConnectorProviderManifestLoader.load(classLoader));
            return catalog;
        } catch (IOException failure) {
            throw new IllegalStateException("unable to load AsyncAPI operation catalog", failure);
        }
    }

    public void validateCallbacks(ConnectorProviderManifestCatalog manifests) {
        Objects.requireNonNull(manifests, "Connector provider manifests must not be null");
        Map<String, ConnectorOperationDescriptor> descriptors = new LinkedHashMap<>();
        manifests.providers().stream()
            .filter(provider -> provider.provider().id().equals(PROVIDER_ID))
            .flatMap(provider -> provider.operations().stream())
            .forEach(op -> descriptors.put(op.kind().value() + ":" + op.id() + ":" + op.majorVersion(), op));
        for (AsyncApiOperationPin pin : operations) {
            ConnectorOperationDescriptor descriptor = descriptors.get(pin.identity());
            if (descriptor == null) {
                if (pin.reply().isPresent()) {
                    throw new IllegalStateException(
                        "AsyncAPI reply pin requires a Connector provider manifest operation: " + pin.identity());
                }
                continue;
            }
            var expected = pin.reply().map(r -> List.of(r.descriptor())).orElse(List.of());
            if (!descriptor.callbacks().equals(expected)) {
                throw new IllegalStateException(
                    "AsyncAPI operation reply callbacks disagree with Connector provider manifest: " + pin.identity());
            }
        }
        descriptors.forEach((identity, descriptor) -> {
            if (!descriptor.callbacks().isEmpty() && find(identity).isEmpty()) {
                throw new IllegalStateException(
                    "Connector provider manifest callback operation has no AsyncAPI pin: " + identity);
            }
        });
    }
}
