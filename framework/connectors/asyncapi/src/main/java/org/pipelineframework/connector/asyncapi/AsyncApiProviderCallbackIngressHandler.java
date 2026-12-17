package org.pipelineframework.connector.asyncapi;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.pipelineframework.awaitable.AwaitCompletionDescriptor;
import org.pipelineframework.awaitable.AwaitInteractionRecord;
import org.pipelineframework.awaitable.ProviderCallbackAdmissionSupport;
import org.pipelineframework.awaitable.ProviderCallbackIngressHandler;
import org.pipelineframework.awaitable.ProviderCallbackIngressRequest;
import org.pipelineframework.awaitable.ProviderCallbackIngressResult;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ProviderCallbackActor;
import org.pipelineframework.connector.ProviderCallbackAuthenticationRequest;
import org.pipelineframework.connector.ProviderCallbackRequest;
import org.pipelineframework.representation.asyncapi.AsyncApiRepresentationBindings;
import tools.jackson.databind.JsonNode;

/**
 * AsyncAPI Connector (asyncapi.client v1) HTTP/CloudEvents reply ingress handler plugged into
 * the shared runtime {@code ProviderCallbackResource} ({@code /pipeline/callbacks/{token}}).
 */
@ApplicationScoped
public final class AsyncApiProviderCallbackIngressHandler implements ProviderCallbackIngressHandler {
    private static final System.Logger LOG = System.getLogger(AsyncApiProviderCallbackIngressHandler.class.getName());
    private static final String CLOUDEVENTS_JSON = "application/cloudevents+json";

    private final Map<ClassLoader, ReplyArtifacts> catalogues = new ConcurrentHashMap<>();
    @Inject ProviderCallbackAdmissionSupport admission;

    public AsyncApiProviderCallbackIngressHandler() {
    }

    public AsyncApiProviderCallbackIngressHandler(ProviderCallbackAdmissionSupport admission) {
        this.admission = Objects.requireNonNull(admission, "admission");
    }

    @Override
    public ConnectorProviderId providerId() {
        return AsyncApiConnector.PROVIDER_ID;
    }

    @Override
    public int providerMajorVersion() {
        return 1;
    }

    @Override
    public Uni<ProviderCallbackIngressResult> handle(ProviderCallbackIngressRequest request) {
        var selection = request.selection();
        var record = request.record();
        var loader = request.loader();
        Optional<AsyncApiReplyPin> pinOpt;
        try {
            pinOpt = artifacts(loader).operations()
                .find(selection.operation().operationId(), selection.operation().majorVersion())
                .flatMap(AsyncApiOperationPin::reply)
                .filter(reply -> reply.id().equals(selection.callback().id()));
        } catch (RuntimeException failure) {
            LOG.log(System.Logger.Level.WARNING, "AsyncAPI reply pin catalogue is unavailable", failure);
            return Uni.createFrom().item(ProviderCallbackIngressResult.unavailable());
        }
        if (pinOpt.isEmpty()) {
            LOG.log(System.Logger.Level.WARNING, "AsyncAPI reply pin is absent for {0}:{1}",
                selection.operation().operationId(), selection.callback().id());
            return Uni.createFrom().item(ProviderCallbackIngressResult.unavailable());
        }
        AsyncApiReplyPin pin = pinOpt.orElseThrow();
        String media = request.mediaType().toLowerCase(Locale.ROOT);
        boolean cloudEventsEnvelope = CLOUDEVENTS_JSON.equals(media);
        if (!cloudEventsEnvelope && !pin.contentType().equalsIgnoreCase(media)) {
            return Uni.createFrom().item(ProviderCallbackIngressResult.rejected());
        }
        var authRequest = new ProviderCallbackAuthenticationRequest(
            new ProviderCallbackRequest(record.tenantId(), record.interactionId(),
                selection.operation(), selection.callback().id()),
            "POST",
            request.headers(),
            request.body(),
            toAuthRequirements(pin.security(), "HEADER"));
        return admission.authenticate(selection, authRequest, loader)
            .chain(actor -> actor
                .map(identity -> mapAndComplete(record, request.descriptor(), pin, request.token(), request.body(),
                    cloudEventsEnvelope, identity, loader))
                .orElseGet(() -> Uni.createFrom().item(ProviderCallbackIngressResult.rejected())));
    }

    private Uni<ProviderCallbackIngressResult> mapAndComplete(
        AwaitInteractionRecord record,
        AwaitCompletionDescriptor descriptor,
        AsyncApiReplyPin pin,
        String token,
        byte[] body,
        boolean cloudEventsEnvelope,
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
            return Uni.createFrom().item(ProviderCallbackIngressResult.unavailable());
        }
        Object canonical;
        try {
            JsonNode parsed = PipelineJson.mapper().reader()
                .with(tools.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(body);
            JsonNode wire = unwrapPayload(Objects.requireNonNull(parsed), cloudEventsEnvelope);
            AsyncApiWireValueValidator.validate(wire, pin.payloadSchema());
            canonical = representations.fromWire(pin.payloadMappingKey(), wire, callbackType);
        } catch (Exception failure) {
            if (failure instanceof IllegalArgumentException || failure instanceof tools.jackson.core.JacksonException
                || failure.getCause() instanceof tools.jackson.core.JacksonException) {
                return Uni.createFrom().item(ProviderCallbackIngressResult.rejected());
            }
            LOG.log(System.Logger.Level.WARNING, "AsyncAPI reply representation mapping is unavailable", failure);
            return Uni.createFrom().item(ProviderCallbackIngressResult.unavailable());
        }
        int status = pin.acknowledgementStatus().orElse(202);
        return admission.complete(record, token, "asyncapi-reply:" + pin.id(), canonical, actor)
            .map(accepted -> ProviderCallbackIngressResult.accepted(status));
    }

    static JsonNode unwrapPayload(JsonNode parsed, boolean requireCloudEventsEnvelope) {
        if (!parsed.isObject()) {
            if (requireCloudEventsEnvelope) {
                throw new IllegalArgumentException("CloudEvents envelope must be a JSON object");
            }
            return parsed;
        }
        boolean looksLikeCloudEvents = parsed.has("specversion") && parsed.has("type")
            && parsed.has("source") && parsed.has("id") && parsed.has("data");
        if (requireCloudEventsEnvelope && !looksLikeCloudEvents) {
            throw new IllegalArgumentException("application/cloudevents+json reply missing required CloudEvents fields");
        }
        if (looksLikeCloudEvents) {
            if (parsed.path("specversion").asString("").isBlank()
                || parsed.path("id").asString("").isBlank()
                || parsed.path("type").asString("").isBlank()
                || parsed.path("source").asString("").isBlank()) {
                throw new IllegalArgumentException("CloudEvents envelope attributes must be non-blank strings");
            }
            return parsed.get("data");
        }
        return parsed;
    }

    static List<ProviderCallbackAuthenticationRequest.SecurityRequirement> toAuthRequirements(
        AsyncApiSecurityConstraint security,
        String targetLocation
    ) {
        return security.requirements().stream()
            .map(req -> new ProviderCallbackAuthenticationRequest.SecurityRequirement(
                req.scheme(),
                req.scopes(),
                List.of(new ProviderCallbackAuthenticationRequest.SecurityTarget(targetLocation, req.scheme()))))
            .toList();
    }

    private ReplyArtifacts artifacts(ClassLoader loader) {
        return catalogues.computeIfAbsent(loader, selected -> new ReplyArtifacts(
            AsyncApiOperationCatalog.load(selected),
            new AsyncApiRepresentationBindings(AsyncApiOperationBindingCatalog.load(selected), selected)));
    }

    private record ReplyArtifacts(AsyncApiOperationCatalog operations, AsyncApiRepresentationBindings representations) { }
}
