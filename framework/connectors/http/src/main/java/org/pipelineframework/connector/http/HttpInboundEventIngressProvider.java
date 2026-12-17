package org.pipelineframework.connector.http;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import jakarta.enterprise.context.ApplicationScoped;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ProviderCallbackAuthenticationRequest;
import org.pipelineframework.event.InboundEventIngressProvider;
import org.pipelineframework.event.InboundEventPinMetadata;
import org.pipelineframework.event.InboundEventSelection;
import org.pipelineframework.representation.http.HttpRepresentationBindings;
import tools.jackson.databind.JsonNode;

/**
 * HTTP Connector ({@code http.client} v1) Quarkus runtime ingress adapter plugged into
 * {@code InboundEventAdmissionService} for release-pinned OpenAPI 3.1 webhook triggers.
 */
@ApplicationScoped
public final class HttpInboundEventIngressProvider implements InboundEventIngressProvider {
    private final Map<ClassLoader, EventArtifacts> catalogues = new ConcurrentHashMap<>();

    @Override
    public ConnectorProviderId providerId() {
        return HttpConnector.PROVIDER_ID;
    }

    @Override
    public int providerMajorVersion() {
        return 1;
    }

    @Override
    public Optional<InboundEventPinMetadata> describe(InboundEventSelection selection, ClassLoader loader) {
        return artifacts(loader).events()
            .find(selection.event().eventId(), selection.event().majorVersion())
            .map(pin -> new InboundEventPinMetadata(
                pin.security().requirements().stream()
                    .map(requirement -> new ProviderCallbackAuthenticationRequest.SecurityRequirement(
                        requirement.scheme(),
                        requirement.scopes(),
                        requirement.targets().stream()
                            .map(target -> new ProviderCallbackAuthenticationRequest.SecurityTarget(
                                target.location().name(), target.name()))
                            .toList()))
                    .toList(),
                Set.of(pin.mediaType()),
                pin.acknowledgementStatus()));
    }

    @Override
    public Object validateAndMap(
        InboundEventSelection selection,
        String mediaType,
        Map<String, List<String>> headers,
        byte[] body,
        ClassLoader loader
    ) {
        EventArtifacts arts = artifacts(loader);
        HttpInboundEventPin pin = arts.events()
            .find(selection.event().eventId(), selection.event().majorVersion())
            .orElseThrow(() -> new IllegalStateException("Pinned HTTP inbound event absent: " + selection.event()));
        Class<?> targetType;
        try {
            targetType = Class.forName(selection.payloadJavaType(), false, loader);
        } catch (ClassNotFoundException failure) {
            throw new IllegalStateException("Inbound event payload type unavailable: " + selection.payloadJavaType(), failure);
        }
        JsonNode wire = Objects.requireNonNull(PipelineJson.mapper().reader()
            .with(tools.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(body));
        HttpWireValueValidator.validate(wire, pin.payloadSchema());
        if (arts.bindings().find(pin.payloadMappingKey()).isPresent()) {
            return arts.representations().fromWire(pin.payloadMappingKey(), wire, targetType);
        }
        try {
            Object converted = PipelineJson.mapper().treeToValue(wire, targetType);
            if (converted == null) {
                throw new IllegalArgumentException("HTTP inbound event payload decoded to null");
            }
            return converted;
        } catch (tools.jackson.core.JacksonException failure) {
            throw new IllegalArgumentException("HTTP inbound event payload cannot map to " + targetType.getName(), failure);
        }
    }

    @Override
    public Optional<String> extractPinnedIdempotencyKey(
        InboundEventSelection selection,
        String mediaType,
        Map<String, List<String>> headers,
        byte[] body,
        ClassLoader loader
    ) {
        HttpInboundEventPin pin = artifacts(loader).events()
            .find(selection.event().eventId(), selection.event().majorVersion())
            .orElseThrow(() -> new IllegalStateException("Pinned HTTP inbound event absent: " + selection.event()));
        if (pin.idempotencyHeader().isPresent()) {
            String lower = pin.idempotencyHeader().orElseThrow().toLowerCase(Locale.ROOT);
            return headers.entrySet().stream()
                .filter(entry -> entry.getKey().toLowerCase(Locale.ROOT).equals(lower))
                .flatMap(entry -> entry.getValue().stream())
                .map(String::trim)
                .filter(value -> !value.isEmpty())
                .findFirst();
        }
        if (pin.idempotencyPayloadPointer().isPresent()) {
            JsonNode parsed = PipelineJson.mapper().readTree(body);
            if (parsed == null) {
                return Optional.empty();
            }
            return extractPointer(parsed, pin.idempotencyPayloadPointer().orElseThrow());
        }
        return Optional.empty();
    }

    private static Optional<String> extractPointer(JsonNode root, String pointer) {
        JsonNode current = root;
        for (String raw : pointer.substring(1).split("/", -1)) {
            String segment = raw.replace("~1", "/").replace("~0", "~");
            if (current.isObject()) {
                if (!current.has(segment)) return Optional.empty();
                current = current.get(segment);
            } else if (current.isArray()) {
                if (!segment.equals("0") && !segment.matches("[1-9][0-9]*")) {
                    return Optional.empty();
                }
                int idx;
                try {
                    idx = Integer.parseInt(segment);
                } catch (NumberFormatException overflow) {
                    return Optional.empty();
                }
                if (idx < 0 || idx >= current.size()) return Optional.empty();
                current = current.get(idx);
            } else {
                return Optional.empty();
            }
        }
        if (!current.isValueNode() || current.isNull()) return Optional.empty();
        String value = current.asString("").strip();
        return value.isBlank() ? Optional.empty() : Optional.of(value);
    }

    private EventArtifacts artifacts(ClassLoader loader) {
        return catalogues.computeIfAbsent(loader, selected -> {
            HttpOperationBindingCatalog bindings = HttpOperationBindingCatalog.load(selected);
            return new EventArtifacts(
                HttpInboundEventCatalog.load(selected),
                bindings,
                new HttpRepresentationBindings(bindings, selected));
        });
    }

    private record EventArtifacts(
        HttpInboundEventCatalog events,
        HttpOperationBindingCatalog bindings,
        HttpRepresentationBindings representations
    ) { }
}
