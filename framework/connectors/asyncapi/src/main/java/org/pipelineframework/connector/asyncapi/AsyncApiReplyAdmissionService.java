package org.pipelineframework.connector.asyncapi;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.pipelineframework.awaitable.AwaitCompletionAdmissionFailure;
import org.pipelineframework.awaitable.AwaitCompletionDescriptor;
import org.pipelineframework.awaitable.AwaitInteractionRecord;
import org.pipelineframework.awaitable.AwaitInteractionStatus;
import org.pipelineframework.awaitable.ConnectorCallbackSelection;
import org.pipelineframework.awaitable.ProviderCallbackAdmissionSupport;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.connector.ProviderCallbackActor;
import org.pipelineframework.connector.ProviderCallbackAuthenticationRequest;
import org.pipelineframework.connector.ProviderCallbackRequest;
import org.pipelineframework.representation.asyncapi.AsyncApiRepresentationBindings;
import tools.jackson.databind.JsonNode;

/**
 * Broker-agnostic AsyncAPI reply admission service for non-HTTP transports (e.g., AWS SQS, Kafka, AMQP).
 *
 * <p>Extracts the signed resume token from the release-pinned {@code reply.correlationIdLocation}, resolves and
 * verifies the waiting interaction, authenticates via the application's {@code ProviderCallbackAuthenticator}
 * with {@code method="MESSAGE"}, validates against the pinned reply schema, maps via
 * {@link AsyncApiRepresentationBindings}, and completes the Await interaction.</p>
 */
@ApplicationScoped
public final class AsyncApiReplyAdmissionService {
    private static final int MAX_BODY_BYTES = 1_048_576;
    private static final int MAX_TOKEN_LENGTH = 8192;
    private static final System.Logger LOG = System.getLogger(AsyncApiReplyAdmissionService.class.getName());

    private final Map<ClassLoader, ReplyArtifacts> catalogues = new ConcurrentHashMap<>();
    @Inject ProviderCallbackAdmissionSupport admission;

    public AsyncApiReplyAdmissionService() {
    }

    public AsyncApiReplyAdmissionService(ProviderCallbackAdmissionSupport admission) {
        this.admission = Objects.requireNonNull(admission, "admission");
    }

    public Uni<AsyncApiReplyDisposition> admitBrokerReply(
        String operationId,
        int operationMajorVersion,
        byte[] rawBody,
        Map<String, List<String>> rawHeaders,
        String securityTargetLocation,
        ClassLoader loader
    ) {
        Objects.requireNonNull(operationId, "operationId");
        Objects.requireNonNull(rawBody, "rawBody");
        Objects.requireNonNull(rawHeaders, "rawHeaders");
        Objects.requireNonNull(securityTargetLocation, "securityTargetLocation");
        Objects.requireNonNull(loader, "loader");

        if (rawBody.length > MAX_BODY_BYTES) {
            return Uni.createFrom().item(AsyncApiReplyDisposition.REJECT);
        }
        Map<String, List<String>> boundedHeaders;
        try {
            boundedHeaders = ProviderCallbackAuthenticationRequest.boundedHeaders(rawHeaders);
        } catch (IllegalArgumentException invalid) {
            return Uni.createFrom().item(AsyncApiReplyDisposition.REJECT);
        }

        Optional<AsyncApiReplyPin> pinOpt;
        try {
            pinOpt = artifacts(loader).operations()
                .find(operationId, operationMajorVersion)
                .flatMap(AsyncApiOperationPin::reply);
        } catch (RuntimeException failure) {
            LOG.log(System.Logger.Level.WARNING, "AsyncAPI reply pin catalogue is unavailable", failure);
            return Uni.createFrom().item(AsyncApiReplyDisposition.RETRY);
        }
        if (pinOpt.isEmpty()) {
            LOG.log(System.Logger.Level.WARNING, "No pinned AsyncAPI reply found for {0}@{1}",
                operationId, operationMajorVersion);
            return Uni.createFrom().item(AsyncApiReplyDisposition.RETRY);
        }
        AsyncApiReplyPin pin = pinOpt.orElseThrow();

        JsonNode parsed;
        boolean structuredCloudEvents = isStructuredCloudEvents(pin, boundedHeaders);
        String token;
        try {
            parsed = Objects.requireNonNull(PipelineJson.mapper().reader()
                .with(tools.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(rawBody));
            token = extractToken(pin, boundedHeaders, parsed, structuredCloudEvents);
            if (token.isBlank() || token.length() > MAX_TOKEN_LENGTH) {
                return Uni.createFrom().item(AsyncApiReplyDisposition.REJECT);
            }
        } catch (Exception invalid) {
            return Uni.createFrom().item(AsyncApiReplyDisposition.REJECT);
        }

        return admission.resolveCallback(token)
            .chain(record -> authenticateAndComplete(record, pin, operationId, operationMajorVersion, token,
                boundedHeaders, rawBody, parsed, structuredCloudEvents, securityTargetLocation, loader))
            .onFailure().recoverWithItem(this::classifyFailure);
    }

    public Uni<AsyncApiReplyDisposition> admitBrokerReply(
        String operationId,
        int operationMajorVersion,
        String rawBody,
        Map<String, String> singleHeaders,
        String securityTargetLocation,
        ClassLoader loader
    ) {
        Objects.requireNonNull(rawBody, "rawBody");
        Objects.requireNonNull(singleHeaders, "singleHeaders");
        Map<String, List<String>> multi = new LinkedHashMap<>();
        singleHeaders.forEach((k, v) -> multi.put(k, List.of(v)));
        return admitBrokerReply(operationId, operationMajorVersion, rawBody.getBytes(StandardCharsets.UTF_8),
            multi, securityTargetLocation, loader);
    }

    private Uni<AsyncApiReplyDisposition> authenticateAndComplete(
        AwaitInteractionRecord record,
        AsyncApiReplyPin pin,
        String operationId,
        int operationMajorVersion,
        String token,
        Map<String, List<String>> headers,
        byte[] rawBody,
        JsonNode parsed,
        boolean structuredCloudEvents,
        String securityTargetLocation,
        ClassLoader loader
    ) {
        if (record.status().terminal() && record.status() != AwaitInteractionStatus.COMPLETED) {
            return Uni.createFrom().item(AsyncApiReplyDisposition.REJECT);
        }
        AwaitCompletionDescriptor descriptor = admission.callbackDescriptor(record);
        ConnectorCallbackSelection selection = descriptor.callback().orElseThrow();
        if (!AsyncApiConnector.PROVIDER_ID.equals(selection.operation().providerId())
            || selection.providerMajorVersion() != 1
            || !operationId.equals(selection.operation().operationId())
            || operationMajorVersion != selection.operation().majorVersion()
            || !pin.id().equals(selection.callback().id())) {
            return Uni.createFrom().item(AsyncApiReplyDisposition.REJECT);
        }
        var authRequest = new ProviderCallbackAuthenticationRequest(
            new ProviderCallbackRequest(record.tenantId(), record.interactionId(),
                selection.operation(), selection.callback().id()),
            "MESSAGE",
            headers,
            rawBody,
            AsyncApiProviderCallbackIngressHandler.toAuthRequirements(pin.security(), securityTargetLocation));
        return admission.authenticate(selection, authRequest, loader)
            .chain(actor -> actor
                .map(identity -> mapAndComplete(record, descriptor, pin, token, parsed, structuredCloudEvents, identity, loader))
                .orElseGet(() -> Uni.createFrom().item(AsyncApiReplyDisposition.REJECT)));
    }

    private Uni<AsyncApiReplyDisposition> mapAndComplete(
        AwaitInteractionRecord record,
        AwaitCompletionDescriptor descriptor,
        AsyncApiReplyPin pin,
        String token,
        JsonNode parsed,
        boolean structuredCloudEvents,
        ProviderCallbackActor actor,
        ClassLoader loader
    ) {
        Class<?> callbackType;
        AsyncApiRepresentationBindings representations;
        try {
            callbackType = Class.forName(descriptor.transportOutputType(), false, loader);
            representations = artifacts(loader).representations();
        } catch (Exception failure) {
            LOG.log(System.Logger.Level.WARNING, "AsyncAPI reply transport type or representation is unavailable", failure);
            return Uni.createFrom().item(AsyncApiReplyDisposition.RETRY);
        }
        Object canonical;
        try {
            JsonNode wire = AsyncApiProviderCallbackIngressHandler.unwrapPayload(parsed, structuredCloudEvents);
            AsyncApiWireValueValidator.validate(wire, pin.payloadSchema());
            canonical = representations.fromWire(pin.payloadMappingKey(), wire, callbackType);
        } catch (Exception failure) {
            if (failure instanceof IllegalArgumentException || failure instanceof tools.jackson.core.JacksonException
                || failure.getCause() instanceof tools.jackson.core.JacksonException) {
                return Uni.createFrom().item(AsyncApiReplyDisposition.REJECT);
            }
            LOG.log(System.Logger.Level.WARNING, "AsyncAPI reply representation mapping is unavailable", failure);
            return Uni.createFrom().item(AsyncApiReplyDisposition.RETRY);
        }
        return admission.complete(record, token, "asyncapi-reply:" + pin.id(), canonical, actor)
            .replaceWith(AsyncApiReplyDisposition.ACKNOWLEDGE);
    }

    private AsyncApiReplyDisposition classifyFailure(Throwable failure) {
        Throwable classified = failure;
        for (int depth = 0; depth < 8 && (classified instanceof java.util.concurrent.CompletionException
            || classified instanceof java.util.concurrent.ExecutionException) && classified.getCause() != null; depth++) {
            classified = classified.getCause();
        }
        if (classified instanceof AwaitCompletionAdmissionFailure) {
            return AsyncApiReplyDisposition.REJECT;
        }
        LOG.log(System.Logger.Level.WARNING, "AsyncAPI broker reply admission is temporarily unavailable", classified);
        return AsyncApiReplyDisposition.RETRY;
    }

    private static boolean isStructuredCloudEvents(AsyncApiReplyPin pin, Map<String, List<String>> headers) {
        if ("application/cloudevents+json".equalsIgnoreCase(pin.contentType())) {
            return true;
        }
        return headers.entrySet().stream()
            .filter(entry -> "content-type".equalsIgnoreCase(entry.getKey()))
            .flatMap(entry -> entry.getValue().stream())
            .anyMatch(value -> {
                String normalized = value.toLowerCase(Locale.ROOT).trim();
                int semi = normalized.indexOf(';');
                String essence = semi >= 0 ? normalized.substring(0, semi).trim() : normalized;
                return "application/cloudevents+json".equals(essence);
            });
    }

    private static String extractToken(
        AsyncApiReplyPin pin,
        Map<String, List<String>> headers,
        JsonNode parsed,
        boolean structuredCloudEvents
    ) {
        if (pin.headerCorrelationName().isPresent()) {
            String headerName = pin.headerCorrelationName().orElseThrow();
            List<String> values = headers.get(headerName);
            if (values == null) {
                String lower = headerName.toLowerCase(Locale.ROOT);
                values = headers.entrySet().stream()
                    .filter(e -> e.getKey().toLowerCase(Locale.ROOT).equals(lower))
                    .map(Map.Entry::getValue)
                    .findFirst()
                    .orElse(List.of());
            }
            if (values.isEmpty() || values.getFirst().isBlank()) {
                throw new IllegalArgumentException("missing reply correlation header: " + headerName);
            }
            return values.getFirst().trim();
        }
        String pointer = pin.payloadCorrelationPointer().orElseThrow();
        JsonNode wire = AsyncApiProviderCallbackIngressHandler.unwrapPayload(parsed, structuredCloudEvents);
        JsonNode current = wire;
        for (String raw : pointer.substring(1).split("/", -1)) {
            String field = raw.replace("~1", "/").replace("~0", "~");
            if (!current.isObject() || !current.has(field)) {
                throw new IllegalArgumentException("missing reply correlation field: " + pointer);
            }
            current = current.get(field);
        }
        if (!current.isValueNode() || current.isNull() || current.asString("").isBlank()) {
            throw new IllegalArgumentException("reply correlation field must be a non-blank scalar: " + pointer);
        }
        return current.asString("").trim();
    }

    private ReplyArtifacts artifacts(ClassLoader loader) {
        return catalogues.computeIfAbsent(loader, selected -> new ReplyArtifacts(
            AsyncApiOperationCatalog.load(selected),
            new AsyncApiRepresentationBindings(AsyncApiOperationBindingCatalog.load(selected), selected)));
    }

    private record ReplyArtifacts(AsyncApiOperationCatalog operations, AsyncApiRepresentationBindings representations) { }
}
