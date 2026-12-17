package org.pipelineframework.connector.http;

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
import org.pipelineframework.representation.http.HttpRepresentationBindings;

/** HTTP Connector (http.client v1) ingress handler plugged into the shared runtime ProviderCallbackResource. */
@ApplicationScoped
public final class HttpProviderCallbackIngressHandler implements ProviderCallbackIngressHandler {
    private static final System.Logger LOG = System.getLogger(HttpProviderCallbackIngressHandler.class.getName());

    private final Map<ClassLoader, CallbackArtifacts> catalogues = new ConcurrentHashMap<>();
    @Inject ProviderCallbackAdmissionSupport admission;

    public HttpProviderCallbackIngressHandler() {
    }

    public HttpProviderCallbackIngressHandler(ProviderCallbackAdmissionSupport admission) {
        this.admission = Objects.requireNonNull(admission, "admission");
    }

    @Override
    public ConnectorProviderId providerId() {
        return HttpConnector.PROVIDER_ID;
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
        Optional<HttpCallbackPin> pinOpt;
        try {
            pinOpt = artifacts(loader).operations().operations().stream()
                .filter(op -> op.kind().equals(selection.operation().kind())
                    && op.operation().equals(selection.operation().operationId())
                    && op.majorVersion() == selection.operation().majorVersion())
                .flatMap(op -> op.callbacks().stream())
                .filter(candidate -> candidate.id().equals(selection.callback().id()))
                .findFirst();
        } catch (RuntimeException failure) {
            LOG.log(System.Logger.Level.WARNING, "HTTP callback pin catalogue is unavailable", failure);
            return Uni.createFrom().item(ProviderCallbackIngressResult.unavailable());
        }
        if (pinOpt.isEmpty()) {
            LOG.log(System.Logger.Level.WARNING, "HTTP callback pin is absent for {0}:{1}",
                selection.operation().operationId(), selection.callback().id());
            return Uni.createFrom().item(ProviderCallbackIngressResult.unavailable());
        }
        HttpCallbackPin pin = pinOpt.orElseThrow();
        if (!pin.mediaType().equalsIgnoreCase(request.mediaType())) {
            return Uni.createFrom().item(ProviderCallbackIngressResult.rejected());
        }
        var authRequest = new ProviderCallbackAuthenticationRequest(
            new ProviderCallbackRequest(record.tenantId(), record.interactionId(),
                selection.operation(), selection.callback().id()),
            "POST",
            request.headers(),
            request.body(),
            pin.security().requirements().stream()
                .map(requirement -> new ProviderCallbackAuthenticationRequest.SecurityRequirement(
                    requirement.scheme(),
                    requirement.scopes(),
                    requirement.targets().stream()
                        .map(target -> new ProviderCallbackAuthenticationRequest.SecurityTarget(
                            target.location().name(), target.name()))
                        .toList()))
                .toList());
        return admission.authenticate(selection, authRequest, loader)
            .chain(actor -> actor
                .map(identity -> mapAndComplete(record, request.descriptor(), pin, request.token(), request.body(),
                    identity, loader))
                .orElseGet(() -> Uni.createFrom().item(ProviderCallbackIngressResult.rejected())));
    }

    private Uni<ProviderCallbackIngressResult> mapAndComplete(
        AwaitInteractionRecord record,
        AwaitCompletionDescriptor descriptor,
        HttpCallbackPin pin,
        String token,
        byte[] body,
        ProviderCallbackActor actor,
        ClassLoader loader
    ) {
        Class<?> callbackType;
        HttpRepresentationBindings representations;
        try {
            callbackType = Class.forName(descriptor.transportOutputType(), false, loader);
            representations = artifacts(loader).representations();
        } catch (Exception failure) {
            LOG.log(System.Logger.Level.WARNING, "Callback transport type or representation is unavailable", failure);
            return Uni.createFrom().item(ProviderCallbackIngressResult.unavailable());
        }
        Object canonical;
        try {
            var wire = PipelineJson.mapper().reader()
                .with(tools.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(body);
            HttpWireValueValidator.validate(Objects.requireNonNull(wire), pin.requestSchema());
            canonical = representations.fromWire(pin.requestMappingKey(), wire, callbackType);
        } catch (Exception failure) {
            if (failure instanceof IllegalArgumentException || failure instanceof tools.jackson.core.JacksonException
                || failure.getCause() instanceof tools.jackson.core.JacksonException) {
                return Uni.createFrom().item(ProviderCallbackIngressResult.rejected());
            }
            LOG.log(System.Logger.Level.WARNING, "Callback representation mapping is unavailable", failure);
            return Uni.createFrom().item(ProviderCallbackIngressResult.unavailable());
        }
        return admission.complete(record, token, "callback:" + pin.id(), canonical, actor)
            .map(accepted -> ProviderCallbackIngressResult.accepted(pin.acknowledgementStatus()));
    }

    private CallbackArtifacts artifacts(ClassLoader loader) {
        return catalogues.computeIfAbsent(loader, selected -> new CallbackArtifacts(
            HttpOperationCatalog.load(selected),
            new HttpRepresentationBindings(HttpOperationBindingCatalog.load(selected), selected)));
    }

    private record CallbackArtifacts(HttpOperationCatalog operations, HttpRepresentationBindings representations) { }
}
