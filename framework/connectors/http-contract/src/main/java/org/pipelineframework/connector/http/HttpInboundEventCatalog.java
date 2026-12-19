package org.pipelineframework.connector.http;

import java.io.IOException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import org.pipelineframework.connector.ConnectorInboundEventIdentity;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ConnectorProviderManifestCatalog;
import org.pipelineframework.connector.ConnectorProviderManifestLoader;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;

/** Strict multi-resource loader for immutable OpenAPI 3.1 webhook inbound event pins. */
public final class HttpInboundEventCatalog {
    public static final String RESOURCE_PATH = "META-INF/pipeline/http-inbound-events.json";
    public static final int SCHEMA_VERSION = 1;
    public static final int MAX_EVENTS = 512;

    private final List<HttpInboundEventPin> events;

    public HttpInboundEventCatalog(List<HttpInboundEventPin> events) {
        Objects.requireNonNull(events, "HTTP inbound event pins must not be null");
        if (events.size() > MAX_EVENTS) {
            throw new IllegalArgumentException("HTTP inbound event pin catalogue exceeds limit");
        }
        Set<String> identities = new HashSet<>();
        this.events = events.stream()
            .map(pin -> Objects.requireNonNull(pin, "HTTP inbound event pin must not be null"))
            .sorted(Comparator.comparing(HttpInboundEventPin::identity))
            .peek(pin -> {
                if (!identities.add(pin.identity())) {
                    throw new IllegalArgumentException("duplicate pinned HTTP inbound event: " + pin.identity());
                }
            })
            .toList();
    }

    public List<HttpInboundEventPin> events() {
        return events;
    }

    public Optional<HttpInboundEventPin> find(String eventId, int majorVersion) {
        return events.stream()
            .filter(pin -> pin.event().equals(eventId) && pin.majorVersion() == majorVersion)
            .findFirst();
    }

    public static HttpInboundEventCatalog load(ClassLoader classLoader) {
        Objects.requireNonNull(classLoader, "HTTP metadata classloader must not be null");
        try {
            Enumeration<URL> resources = classLoader.getResources(RESOURCE_PATH);
            List<URL> ordered = new ArrayList<>();
            while (resources.hasMoreElements()) ordered.add(resources.nextElement());
            ordered.sort(Comparator.comparing(URL::toExternalForm));
            Map<String, HttpInboundEventPin> pins = new LinkedHashMap<>();
            for (URL resource : ordered) {
                try (var stream = resource.openStream()) {
                    byte[] bytes = stream.readNBytes(HttpPinnedJson.MAX_RESOURCE_BYTES + 1);
                    if (bytes.length > HttpPinnedJson.MAX_RESOURCE_BYTES) {
                        throw new IllegalArgumentException("HTTP inbound event pin resource exceeds size limit");
                    }
                    for (HttpInboundEventPin pin : read(new String(bytes, StandardCharsets.UTF_8)).events()) {
                        HttpInboundEventPin previous = pins.putIfAbsent(pin.identity(), pin);
                        if (previous != null && !previous.equals(pin)) {
                            throw new IllegalArgumentException(
                                "conflicting pinned HTTP inbound event: " + pin.identity());
                        }
                    }
                }
            }
            HttpInboundEventCatalog catalogue = new HttpInboundEventCatalog(List.copyOf(pins.values()));
            catalogue.validateAgainstManifest(ConnectorProviderManifestLoader.load(classLoader));
            return catalogue;
        } catch (IOException failure) {
            throw new IllegalStateException("unable to load pinned HTTP inbound events", failure);
        }
    }

    public void validateAgainstManifest(ConnectorProviderManifestCatalog manifests) {
        ConnectorProviderId providerId = ConnectorProviderId.of("http.client");
        for (HttpInboundEventPin pin : events) {
            ConnectorInboundEventIdentity identity = new ConnectorInboundEventIdentity(
                providerId, pin.event(), pin.majorVersion());
            var descriptor = Optional.ofNullable(manifests.inboundEvents().get(identity));
            if (descriptor.isEmpty()) {
                throw new IllegalArgumentException("HTTP inbound event pin requires a provider-manifest entry: " + identity);
            }
            if (!descriptor.orElseThrow().equals(pin.descriptor())) {
                throw new IllegalArgumentException("HTTP inbound event pin and provider manifest disagree: " + identity);
            }
        }
        manifests.inboundEvents().forEach((identity, descriptor) -> {
            if (identity.providerId().equals(providerId)
                && find(identity.eventId(), identity.majorVersion()).isEmpty()) {
                throw new IllegalArgumentException("provider inbound event has no HTTP pin: " + identity);
            }
        });
    }

    public String json() {
        var root = JsonNodeFactory.instance.objectNode();
        root.put("schemaVersion", SCHEMA_VERSION);
        root.put("provider", "http.client");
        var array = root.putArray("inboundEvents");
        events.forEach(pin -> array.add(pin.toJson()));
        return HttpPinnedJson.canonicalize(root) + "\n";
    }

    public static HttpInboundEventCatalog read(String json) {
        JsonNode root = HttpPinnedJson.parse(json);
        fields(root, Set.of("schemaVersion", "provider", "inboundEvents"), "HTTP inbound event catalogue");
        if (!root.path("schemaVersion").isInt() || root.path("schemaVersion").asInt() != SCHEMA_VERSION
            || !"http.client".equals(requiredText(root, "provider"))) {
            throw new IllegalArgumentException("unsupported pinned HTTP inbound event catalogue");
        }
        JsonNode array = root.path("inboundEvents");
        if (!array.isArray() || array.size() > MAX_EVENTS) {
            throw new IllegalArgumentException("pinned HTTP inboundEvents must be a bounded array");
        }
        List<HttpInboundEventPin> result = new ArrayList<>();
        array.forEach(node -> result.add(pin(node)));
        return new HttpInboundEventCatalog(result);
    }

    private static HttpInboundEventPin pin(JsonNode node) {
        fields(node, Set.of("event", "majorVersion", "input", "webhookName", "method", "mediaType",
            "payloadSchema", "payloadSchemaFingerprint", "payloadMapping", "security",
            "idempotencyHeader", "idempotencyPayloadPointer", "acknowledgementStatus",
            "sourceFingerprint", "eventFingerprint"), "HTTP inbound event pin");
        if (!node.has("payloadSchema")) {
            throw new IllegalArgumentException("HTTP inbound event payloadSchema is required");
        }
        HttpWireSchema schema = new HttpWireSchema(
            HttpPinnedJson.canonicalize(node.get("payloadSchema")),
            requiredText(node, "payloadSchemaFingerprint"));
        return new HttpInboundEventPin(
            requiredText(node, "event"),
            requiredInt(node, "majorVersion"),
            requiredText(node, "input"),
            requiredText(node, "webhookName"),
            requiredText(node, "method"),
            requiredText(node, "mediaType"),
            schema,
            requiredText(node, "payloadMapping"),
            security(array(node, "security")),
            optionalText(node, "idempotencyHeader"),
            optionalText(node, "idempotencyPayloadPointer"),
            requiredInt(node, "acknowledgementStatus"),
            requiredText(node, "sourceFingerprint"),
            requiredText(node, "eventFingerprint"));
    }

    private static HttpSecurityConstraint security(JsonNode values) {
        List<HttpSecurityRequirement> security = new ArrayList<>();
        values.forEach(requirement -> {
            fields(requirement, Set.of("scheme", "scopes", "targets"), "HTTP security requirement");
            List<String> scopes = new ArrayList<>();
            array(requirement, "scopes").forEach(scope -> scopes.add(text(scope, "HTTP security scope")));
            List<HttpAuthorizationTarget> targets = new ArrayList<>();
            array(requirement, "targets").forEach(target -> {
                fields(target, Set.of("location", "name"), "HTTP authorization target");
                targets.add(new HttpAuthorizationTarget(
                    HttpParameterLocation.valueOf(requiredText(target, "location")), requiredText(target, "name")));
            });
            security.add(new HttpSecurityRequirement(requiredText(requirement, "scheme"), scopes, targets));
        });
        return new HttpSecurityConstraint(security);
    }

    private static JsonNode array(JsonNode node, String field) {
        JsonNode value = node.path(field);
        if (!value.isArray()) throw new IllegalArgumentException("HTTP inbound pin field '" + field + "' must be an array");
        return value;
    }

    private static void fields(JsonNode node, Set<String> allowed, String subject) {
        if (!node.isObject()) throw new IllegalArgumentException(subject + " must be an object");
        node.propertyNames().forEach(field -> {
            if (!allowed.contains(field)) throw new IllegalArgumentException(subject + " contains unknown field '" + field + "'");
        });
    }

    private static String requiredText(JsonNode node, String field) {
        JsonNode value = node.path(field);
        if (!value.isString() || value.textValue().isBlank()) {
            throw new IllegalArgumentException("HTTP inbound pin field '" + field + "' must be a non-blank string");
        }
        return value.textValue();
    }

    private static Optional<String> optionalText(JsonNode node, String field) {
        return node.has(field) ? Optional.of(requiredText(node, field)) : Optional.empty();
    }

    private static int requiredInt(JsonNode node, String field) {
        JsonNode value = node.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToInt()) {
            throw new IllegalArgumentException("HTTP inbound pin field '" + field + "' must be an integer");
        }
        return value.intValue();
    }

    private static String text(JsonNode node, String subject) {
        if (!node.isString() || node.textValue().isBlank()) {
            throw new IllegalArgumentException(subject + " must be a non-blank string");
        }
        return node.textValue();
    }
}
