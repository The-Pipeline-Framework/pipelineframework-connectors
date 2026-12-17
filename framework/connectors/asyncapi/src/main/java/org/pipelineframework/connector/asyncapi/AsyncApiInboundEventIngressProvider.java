package org.pipelineframework.connector.asyncapi;

import java.util.LinkedHashSet;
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
import org.pipelineframework.event.InboundEventIngressProvider;
import org.pipelineframework.event.InboundEventPinMetadata;
import org.pipelineframework.event.InboundEventSelection;
import org.pipelineframework.representation.asyncapi.AsyncApiRepresentationBindings;
import tools.jackson.databind.JsonNode;

/**
 * AsyncAPI Connector ({@code asyncapi.client} v1) ingress provider plugged into runtime
 * {@code InboundEventAdmissionService} for release-pinned {@code action: receive} triggers.
 */
@ApplicationScoped
public final class AsyncApiInboundEventIngressProvider implements InboundEventIngressProvider {
    private static final String CLOUDEVENTS_JSON = "application/cloudevents+json";
    private final Map<ClassLoader, EventArtifacts> catalogues = new ConcurrentHashMap<>();

    @Override
    public ConnectorProviderId providerId() {
        return AsyncApiConnector.PROVIDER_ID;
    }

    @Override
    public int providerMajorVersion() {
        return 1;
    }

    @Override
    public Optional<InboundEventPinMetadata> describe(InboundEventSelection selection, ClassLoader loader) {
        return artifacts(loader).events()
            .find(selection.event().eventId(), selection.event().majorVersion())
            .map(pin -> {
                Set<String> mediaTypes = new LinkedHashSet<>();
                mediaTypes.add(pin.contentType());
                if (pin.cloudEventsMode() == AsyncApiCloudEventsPin.Mode.STRUCTURED) {
                    mediaTypes.add(CLOUDEVENTS_JSON);
                }
                String targetLoc = AsyncApiProtocol.HTTP.equals(pin.protocol()) ? "HEADER" : "BROKER_ATTRIBUTE";
                return new InboundEventPinMetadata(
                    AsyncApiProviderCallbackIngressHandler.toAuthRequirements(pin.security(), targetLoc),
                    mediaTypes,
                    pin.acknowledgementStatus());
            });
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
        AsyncApiInboundEventPin pin = arts.events()
            .find(selection.event().eventId(), selection.event().majorVersion())
            .orElseThrow(() -> new IllegalStateException("Pinned AsyncAPI inbound event absent: " + selection.event()));
        Class<?> targetType;
        try {
            targetType = Class.forName(selection.payloadJavaType(), false, loader);
        } catch (ClassNotFoundException failure) {
            throw new IllegalStateException("Inbound event payload type unavailable: " + selection.payloadJavaType(), failure);
        }
        JsonNode parsed = Objects.requireNonNull(PipelineJson.mapper().reader()
            .with(tools.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(body));
        boolean structuredCloudEvents = CLOUDEVENTS_JSON.equalsIgnoreCase(mediaType);
        JsonNode wire = AsyncApiProviderCallbackIngressHandler.unwrapPayload(parsed, structuredCloudEvents);
        AsyncApiWireValueValidator.validate(wire, pin.payloadSchema());
        if (arts.bindings().find(pin.payloadMappingKey()).isPresent()) {
            return arts.representations().fromWire(pin.payloadMappingKey(), wire, targetType);
        }
        try {
            Object converted = PipelineJson.mapper().treeToValue(wire, targetType);
            if (converted == null) {
                throw new IllegalArgumentException("AsyncAPI inbound event payload decoded to null");
            }
            return converted;
        } catch (tools.jackson.core.JacksonException failure) {
            throw new IllegalArgumentException("AsyncAPI inbound event payload cannot map to " + targetType.getName(), failure);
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
        AsyncApiInboundEventPin pin = artifacts(loader).events()
            .find(selection.event().eventId(), selection.event().majorVersion())
            .orElseThrow(() -> new IllegalStateException("Pinned AsyncAPI inbound event absent: " + selection.event()));
        if (pin.idempotencyKey().isEmpty()) {
            return Optional.empty();
        }
        boolean structuredCloudEvents = CLOUDEVENTS_JSON.equalsIgnoreCase(mediaType)
            || isStructuredCloudEvents(pin, headers);
        var keyPin = pin.idempotencyKey().orElseThrow();
        return switch (keyPin.location()) {
            case HEADER -> headerValue(headers, keyPin.target().orElseThrow());
            case CLOUDEVENTS_ID -> headerValue(headers, "ce-id").or(() -> {
                if (!structuredCloudEvents) {
                    return Optional.empty();
                }
                JsonNode parsed = PipelineJson.mapper().readTree(body);
                if (parsed != null && parsed.isObject() && parsed.has("id") && parsed.get("id").isString()) {
                    String id = parsed.get("id").asString("").trim();
                    return id.isEmpty() ? Optional.empty() : Optional.of(id);
                }
                return Optional.empty();
            });
            case PAYLOAD_POINTER -> {
                JsonNode parsed = PipelineJson.mapper().readTree(body);
                if (parsed == null) yield Optional.empty();
                JsonNode wire = AsyncApiProviderCallbackIngressHandler.unwrapPayload(parsed, structuredCloudEvents);
                yield extractPointer(wire, keyPin.target().orElseThrow());
            }
            case BROKER_DEDUPLICATION_ID -> headerValue(headers, "MessageDeduplicationId")
                .or(() -> headerValue(headers, "MessageId"));
        };
    }

    private static boolean isStructuredCloudEvents(AsyncApiInboundEventPin pin, Map<String, List<String>> headers) {
        if (CLOUDEVENTS_JSON.equalsIgnoreCase(pin.contentType())) {
            return true;
        }
        return headerValue(headers, "content-type")
            .map(raw -> {
                String normalized = raw.toLowerCase(Locale.ROOT).trim();
                int semi = normalized.indexOf(';');
                String essence = semi >= 0 ? normalized.substring(0, semi).trim() : normalized;
                return CLOUDEVENTS_JSON.equals(essence);
            })
            .orElse(false);
    }

    private static Optional<String> headerValue(Map<String, List<String>> headers, String target) {
        String lower = target.toLowerCase(Locale.ROOT);
        return headers.entrySet().stream()
            .filter(entry -> entry.getKey().toLowerCase(Locale.ROOT).equals(lower))
            .flatMap(entry -> entry.getValue().stream())
            .map(String::trim)
            .filter(value -> !value.isEmpty())
            .findFirst();
    }

    private static Optional<String> extractPointer(JsonNode root, String pointer) {
        JsonNode current = root;
        for (String raw : pointer.substring(1).split("/", -1)) {
            String field = raw.replace("~1", "/").replace("~0", "~");
            if (!current.isObject() || !current.has(field)) return Optional.empty();
            current = current.get(field);
        }
        if (!current.isValueNode() || current.isNull()) return Optional.empty();
        String value = current.asString("").trim();
        return value.isEmpty() ? Optional.empty() : Optional.of(value);
    }

    private EventArtifacts artifacts(ClassLoader loader) {
        return catalogues.computeIfAbsent(loader, selected -> {
            AsyncApiOperationBindingCatalog bindings = AsyncApiOperationBindingCatalog.load(selected);
            return new EventArtifacts(
                AsyncApiInboundEventCatalog.load(selected),
                bindings,
                new AsyncApiRepresentationBindings(bindings, selected));
        });
    }

    private record EventArtifacts(
        AsyncApiInboundEventCatalog events,
        AsyncApiOperationBindingCatalog bindings,
        AsyncApiRepresentationBindings representations
    ) { }
}
