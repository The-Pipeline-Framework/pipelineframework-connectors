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

/** Immutable catalog of release-pinned AsyncAPI 3.0 inbound event triggers. */
public record AsyncApiInboundEventCatalog(List<AsyncApiInboundEventPin> events) {
    public static final String RESOURCE_PATH = "META-INF/pipeline/asyncapi-inbound-events.json";
    public static final int SCHEMA_VERSION = 1;

    public AsyncApiInboundEventCatalog {
        Objects.requireNonNull(events, "AsyncAPI inbound events must not be null");
        Map<String, AsyncApiInboundEventPin> unique = new LinkedHashMap<>();
        events.stream().sorted(Comparator.comparing(AsyncApiInboundEventPin::identity)).forEach(pin -> {
            if (unique.putIfAbsent(pin.identity(), pin) != null) {
                throw new IllegalArgumentException("duplicate AsyncAPI inbound event pin: " + pin.identity());
            }
        });
        events = List.copyOf(unique.values());
    }

    public static AsyncApiInboundEventCatalog empty() {
        return new AsyncApiInboundEventCatalog(List.of());
    }

    public Optional<AsyncApiInboundEventPin> find(String eventId, int majorVersion) {
        return events.stream()
            .filter(pin -> pin.event().equals(eventId) && pin.majorVersion() == majorVersion)
            .findFirst();
    }

    public String json() {
        ObjectNode root = JsonNodeFactory.instance.objectNode();
        root.put("schemaVersion", SCHEMA_VERSION);
        ArrayNode items = root.putArray("events");
        events.forEach(pin -> items.add(pin.toJson()));
        return AsyncApiPinnedJson.canonicalize(root) + "\n";
    }

    public static AsyncApiInboundEventCatalog read(String json) {
        JsonNode root = AsyncApiPinnedJson.parse(json);
        if (!root.isObject() || root.path("schemaVersion").asInt(-1) != SCHEMA_VERSION
            || !root.path("events").isArray()) {
            throw new IllegalArgumentException("AsyncAPI inbound event catalog must be schemaVersion 1 with an events array");
        }
        List<AsyncApiInboundEventPin> pins = new ArrayList<>();
        root.path("events").forEach(entry -> pins.add(AsyncApiInboundEventPin.fromJson(entry)));
        return new AsyncApiInboundEventCatalog(pins);
    }

    public static AsyncApiInboundEventCatalog load(ClassLoader classLoader) {
        Objects.requireNonNull(classLoader, "classLoader must not be null");
        try {
            Enumeration<URL> urls = classLoader.getResources(RESOURCE_PATH);
            List<URL> ordered = new ArrayList<>();
            while (urls.hasMoreElements()) ordered.add(urls.nextElement());
            ordered.sort(Comparator.comparing(URL::toExternalForm));
            Map<String, AsyncApiInboundEventPin> merged = new LinkedHashMap<>();
            for (URL url : ordered) {
                try (InputStream in = url.openStream()) {
                    byte[] bytes = in.readNBytes(AsyncApiPinnedJson.MAX_RESOURCE_BYTES + 1);
                    if (bytes.length > AsyncApiPinnedJson.MAX_RESOURCE_BYTES) {
                        throw new IllegalArgumentException("AsyncAPI inbound event catalog exceeds size limit: " + url);
                    }
                    AsyncApiInboundEventCatalog parsed = read(new String(bytes, StandardCharsets.UTF_8));
                    for (AsyncApiInboundEventPin pin : parsed.events()) {
                        AsyncApiInboundEventPin previous = merged.putIfAbsent(pin.identity(), pin);
                        if (previous != null && !previous.equals(pin)) {
                            throw new IllegalArgumentException("conflicting AsyncAPI inbound event pin: " + pin.identity());
                        }
                    }
                }
            }
            return new AsyncApiInboundEventCatalog(List.copyOf(merged.values()));
        } catch (IOException failure) {
            throw new IllegalStateException("unable to load AsyncAPI inbound event pins", failure);
        }
    }
}
