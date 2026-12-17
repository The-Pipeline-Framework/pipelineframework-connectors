package org.pipelineframework.connector.asyncapi;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Any;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.pipelineframework.config.pipeline.PipelineJson;
import org.pipelineframework.connector.CommandCapabilities;
import org.pipelineframework.connector.CommandConfirmation;
import org.pipelineframework.connector.CommandInvocation;
import org.pipelineframework.connector.CommandOperation;
import org.pipelineframework.connector.CommandOutcome;
import org.pipelineframework.connector.ConnectionResolutionException;
import org.pipelineframework.connector.ConnectionResolutionRequest;
import org.pipelineframework.connector.ConnectionResolver;
import org.pipelineframework.connector.ConnectorConfigSchema;
import org.pipelineframework.connector.ConnectorExecutionContext;
import org.pipelineframework.connector.ConnectorOperation;
import org.pipelineframework.connector.ConnectorOperationCallbackDescriptor;
import org.pipelineframework.connector.ConnectorOperationDescriptor;
import org.pipelineframework.connector.ConnectorProvider;
import org.pipelineframework.connector.ConnectorProviderArtifactDescriptor;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ConnectorProviderManifestCatalog;
import org.pipelineframework.connector.ConnectorProviderManifestLoader;
import org.pipelineframework.connector.ConnectorProviderVersion;
import org.pipelineframework.connector.ConnectorRuntimeContext;
import org.pipelineframework.representation.asyncapi.AsyncApiRepresentationBindings;
import tools.jackson.databind.JsonNode;

/** Executes release-pinned AsyncAPI 3.0 operations as ordinary TPF Commands via pluggable transport providers. */
@ApplicationScoped
public final class AsyncApiConnector implements ConnectorProvider<AsyncApiProviderConfiguration> {
    public static final ConnectorProviderId PROVIDER_ID = ConnectorProviderId.of("asyncapi.client");
    private static final ConnectorConfigSchema<AsyncApiProviderConfiguration> PROVIDER_SCHEMA =
        ConnectorConfigSchema.record(AsyncApiProviderConfiguration.class, "asyncapi.client.provider", 1);
    private static final ConnectorConfigSchema<AsyncApiOperationConfiguration> OPERATION_SCHEMA =
        ConnectorConfigSchema.record(AsyncApiOperationConfiguration.class, "asyncapi.client.operation", 1);

    private final AtomicReference<Optional<ActiveBinding>> active = new AtomicReference<>(Optional.empty());
    private final AsyncApiRepresentationBindings representations;
    private final Map<String, AsyncApiTransportProvider<?>> transports;
    private final List<? extends ConnectorOperation> operations;

    @Inject
    public AsyncApiConnector(@Any Instance<AsyncApiTransportProvider<?>> cdiTransports) {
        this(ConnectorProviderManifestLoader.metadataClassLoader(AsyncApiConnector.class),
            discoverTransports(Optional.ofNullable(cdiTransports),
                ConnectorProviderManifestLoader.metadataClassLoader(AsyncApiConnector.class)));
    }

    public AsyncApiConnector() {
        this(ConnectorProviderManifestLoader.metadataClassLoader(AsyncApiConnector.class),
            discoverTransports(Optional.empty(),
                ConnectorProviderManifestLoader.metadataClassLoader(AsyncApiConnector.class)));
    }

    AsyncApiConnector(ClassLoader classLoader, Collection<? extends AsyncApiTransportProvider<?>> transportProviders) {
        this(AsyncApiOperationCatalog.load(classLoader), AsyncApiOperationBindingCatalog.load(classLoader),
            ConnectorProviderManifestLoader.load(classLoader), transportProviders, classLoader);
    }

    AsyncApiConnector(
        AsyncApiOperationCatalog pins,
        AsyncApiOperationBindingCatalog bindings,
        ConnectorProviderManifestCatalog manifests,
        Collection<? extends AsyncApiTransportProvider<?>> transportProviders,
        ClassLoader classLoader
    ) {
        validatePins(pins, bindings, manifests);
        this.transports = indexTransports(transportProviders);
        validateTransportCoverage(pins, this.transports);
        this.representations = new AsyncApiRepresentationBindings(bindings, classLoader);
        this.operations = pins.operations().stream().map(PinnedSendOperation::new).toList();
    }

    @Override
    public ConnectorProviderId id() {
        return PROVIDER_ID;
    }

    @Override
    public ConnectorProviderVersion version() {
        return new ConnectorProviderVersion(1, 0);
    }

    @Override
    public Collection<? extends ConnectorOperation> operations() {
        return operations;
    }

    @Override
    public Optional<ConnectorConfigSchema<AsyncApiProviderConfiguration>> configurationSchema() {
        return Optional.of(PROVIDER_SCHEMA);
    }

    @Override
    public CompletionStage<Void> start(ConnectorRuntimeContext context, AsyncApiProviderConfiguration configuration) {
        active.set(Optional.of(new ActiveBinding(context, configuration)));
        return CompletableFuture.completedStage(null);
    }

    @Override
    public CompletionStage<Void> stop(ConnectorRuntimeContext context) {
        active.set(Optional.empty());
        return CompletableFuture.completedStage(null);
    }

    @SuppressWarnings("unchecked")
    private <C extends AsyncApiConnection> CompletionStage<CommandOutcome<Object>> dispatchWithTransport(
        AsyncApiTransportProvider<C> transport,
        AsyncApiOperationPin pin,
        JsonNode mappedWire,
        JsonNode canonicalInputTree,
        CommandInvocation<Object, AsyncApiOperationConfiguration> invocation,
        ActiveBinding binding
    ) {
        return resolveConnection(binding, transport.connectionType(), invocation.executionContext())
            .handle((connection, resolutionFailure) -> {
                if (resolutionFailure != null || connection == null) {
                    return completedRetryable("asyncapi-connection-unavailable");
                }
                if (!pin.channelBinding().protocol().equals(connection.protocol())) {
                    return completedTerminal("asyncapi-protocol-mismatch");
                }
                Set<String> requiredSchemes = pin.security().requirements().stream()
                    .map(AsyncApiSecurityRequirement::scheme).collect(Collectors.toUnmodifiableSet());
                if (!connection.securityCapabilities().containsAll(requiredSchemes)) {
                    return completedTerminal("asyncapi-authorization-failed");
                }
                AsyncApiPublishRequest<C> request;
                try {
                    request = AsyncApiMessageProjector.project(pin, mappedWire, canonicalInputTree, connection,
                        binding.configuration(), invocation.dispatchIdentity(), invocation.callbackContext(),
                        invocation.executionContext());
                } catch (RuntimeException invalid) {
                    return completedTerminal("asyncapi-invalid-request");
                }
                CompletionStage<AsyncApiPublishResult> sent;
                try {
                    sent = Objects.requireNonNull(transport.send(request),
                        "AsyncAPI transport returned a null stage");
                } catch (RuntimeException notDispatched) {
                    return completedRetryable("asyncapi-dispatch-not-started");
                }
                return sent.handle((result, sendFailure) -> {
                    if (sendFailure != null || result == null) {
                        return ambiguous("asyncapi-dispatch-ambiguous");
                    }
                    return interpretResult(pin, result, invocation.outputType());
                });
            }).thenCompose(stage -> stage);
    }

    private CommandOutcome<Object> interpretResult(
        AsyncApiOperationPin pin,
        AsyncApiPublishResult result,
        Class<?> outputType
    ) {
        return switch (result) {
            case AsyncApiPublishResult.Accepted accepted -> {
                if (!accepted.confirmation().satisfies(pin.acknowledgement().confirmation())) {
                    yield ambiguous("asyncapi-confirmation-insufficient");
                }
                try {
                    AsyncApiWireValueValidator.validate(accepted.normalizedReceipt(), pin.acknowledgement().schema());
                    Object canonicalOutput = representations.fromWire(
                        pin.acknowledgement().mappingKey(), accepted.normalizedReceipt(), outputType);
                    yield new CommandOutcome.Succeeded<>(canonicalOutput,
                        new CommandConfirmation(accepted.confirmation(), false), accepted.references());
                } catch (RuntimeException invalid) {
                    yield ambiguous("asyncapi-receipt-ambiguous");
                }
            }
            case AsyncApiPublishResult.RetryableFailure retryable ->
                new CommandOutcome.RetryableFailure<>(retryable.code(), List.of());
            case AsyncApiPublishResult.TerminalFailure terminal ->
                new CommandOutcome.TerminalFailure<>(terminal.code(), List.of());
            case AsyncApiPublishResult.Ambiguous ambiguous -> ambiguous(ambiguous.code());
        };
    }

    private <C extends AsyncApiConnection> CompletionStage<C> resolveConnection(
        ActiveBinding binding,
        Class<C> connectionType,
        ConnectorExecutionContext executionContext
    ) {
        try {
            ConnectionResolver resolver = binding.context().connectionResolver().orElseThrow(() ->
                new ConnectionResolutionException("No host ConnectionResolver is configured for pinned AsyncAPI"));
            CompletionStage<C> stage = resolver.resolve(new ConnectionResolutionRequest<>(
                binding.configuration().connection(), connectionType, executionContext));
            return Objects.requireNonNull(stage, "host ConnectionResolver returned a null AsyncAPI stage");
        } catch (RuntimeException failure) {
            return CompletableFuture.failedStage(failure);
        }
    }

    private final class PinnedSendOperation implements CommandOperation<Object, AsyncApiOperationConfiguration, Object> {
        private final AsyncApiOperationPin pin;
        private final CommandCapabilities capabilities;

        private PinnedSendOperation(AsyncApiOperationPin pin) {
            this.pin = pin;
            this.capabilities = pin.commandCapabilities();
        }

        @Override
        public String id() {
            return pin.operation();
        }

        @Override
        public int majorVersion() {
            return pin.majorVersion();
        }

        @Override
        public CommandCapabilities capabilities() {
            return capabilities;
        }

        @Override
        public List<ConnectorOperationCallbackDescriptor> callbacks() {
            return pin.reply().map(r -> List.of(r.descriptor())).orElse(List.of());
        }

        @Override
        public Optional<ConnectorConfigSchema<AsyncApiOperationConfiguration>> configurationSchema() {
            return Optional.of(OPERATION_SCHEMA);
        }

        @Override
        public CompletionStage<CommandOutcome<Object>> dispatch(
            CommandInvocation<Object, AsyncApiOperationConfiguration> invocation
        ) {
            try {
                pin.selectReply(invocation.callbackContext());
            } catch (IllegalArgumentException invalid) {
                return completedTerminal("asyncapi-invalid-callback-context");
            }
            Optional<ActiveBinding> activeBinding = active.get();
            if (activeBinding.isEmpty()) {
                return completedRetryable("asyncapi-connection-unavailable");
            }
            ActiveBinding binding = activeBinding.orElseThrow();
            AsyncApiTransportProvider<?> transport = transports.get(pin.channelBinding().protocol());
            if (transport == null) {
                return completedTerminal("asyncapi-transport-unavailable");
            }
            final JsonNode mappedWire;
            final JsonNode canonicalTree;
            try {
                mappedWire = representations.toWire(pin.payloadMappingKey(), invocation.input());
                canonicalTree = PipelineJson.mapper().valueToTree(invocation.input());
            } catch (RuntimeException invalid) {
                return completedTerminal("asyncapi-invalid-request");
            }
            return dispatchWithTransport(transport, pin, mappedWire, canonicalTree, invocation, binding);
        }
    }

    private static Collection<AsyncApiTransportProvider<?>> discoverTransports(
        Optional<Instance<AsyncApiTransportProvider<?>>> cdiTransports,
        ClassLoader classLoader
    ) {
        List<AsyncApiTransportProvider<?>> cdi = new ArrayList<>();
        cdiTransports.ifPresent(transports -> transports.forEach(cdi::add));
        List<AsyncApiTransportProvider<?>> spi = new ArrayList<>();
        ServiceLoader.load(AsyncApiTransportProvider.class, classLoader).forEach(spi::add);
        return mergeDiscoveredTransports(cdi, spi);
    }

    static Collection<AsyncApiTransportProvider<?>> mergeDiscoveredTransports(
        Collection<? extends AsyncApiTransportProvider<?>> cdiProviders,
        Collection<? extends AsyncApiTransportProvider<?>> spiProviders
    ) {
        List<AsyncApiTransportProvider<?>> found = new ArrayList<>();
        Set<Class<?>> seenClasses = new HashSet<>();
        Set<String> cdiProtocols = new HashSet<>();
        for (AsyncApiTransportProvider<?> provider : cdiProviders) {
            Objects.requireNonNull(provider, "AsyncAPI transport provider must not be null");
            found.add(provider);
            seenClasses.add(provider.getClass());
            for (String protocol : provider.supportedProtocols()) {
                cdiProtocols.add(AsyncApiProtocol.normalize(protocol));
            }
        }
        for (AsyncApiTransportProvider<?> provider : spiProviders) {
            Objects.requireNonNull(provider, "AsyncAPI transport provider must not be null");
            if (seenClasses.contains(provider.getClass())) {
                continue;
            }
            Set<String> spiProtocols = provider.supportedProtocols().stream()
                .map(AsyncApiProtocol::normalize)
                .collect(Collectors.toUnmodifiableSet());
            // Skip ServiceLoader instances whose protocols are already supplied by CDI beans
            // (including CDI client-proxy subclasses that do not equal the raw implementation class).
            if (!spiProtocols.isEmpty() && cdiProtocols.containsAll(spiProtocols)) {
                continue;
            }
            if (seenClasses.add(provider.getClass())) {
                found.add(provider);
            }
        }
        return List.copyOf(found);
    }

    private static Map<String, AsyncApiTransportProvider<?>> indexTransports(
        Collection<? extends AsyncApiTransportProvider<?>> providers
    ) {
        Map<String, AsyncApiTransportProvider<?>> indexed = new LinkedHashMap<>();
        if (providers == null) return Map.of();
        for (AsyncApiTransportProvider<?> provider : providers) {
            Objects.requireNonNull(provider, "AsyncAPI transport provider must not be null");
            for (String protocol : provider.supportedProtocols()) {
                String normalized = AsyncApiProtocol.normalize(protocol);
                if (indexed.putIfAbsent(normalized, provider) != null) {
                    throw new IllegalStateException("duplicate AsyncAPI transport provider registered for protocol: " + normalized);
                }
            }
        }
        return Map.copyOf(indexed);
    }

    private static void validateTransportCoverage(
        AsyncApiOperationCatalog pins,
        Map<String, AsyncApiTransportProvider<?>> transports
    ) {
        for (AsyncApiOperationPin pin : pins.operations()) {
            String protocol = pin.channelBinding().protocol();
            if (!transports.containsKey(protocol)) {
                throw new IllegalStateException(
                    "pinned AsyncAPI operation '" + pin.identity() + "' requires protocol '" + protocol
                        + "' but no matching AsyncApiTransportProvider is on the classpath");
            }
        }
    }

    private static void validatePins(
        AsyncApiOperationCatalog pins,
        AsyncApiOperationBindingCatalog bindings,
        ConnectorProviderManifestCatalog manifests
    ) {
        pins.validateCallbacks(manifests);
        Optional<ConnectorProviderArtifactDescriptor> imported = manifests.providers().stream()
            .filter(provider -> provider.provider().id().equals(PROVIDER_ID)).findFirst();
        if (pins.operations().isEmpty() && imported.isEmpty()) return;
        ConnectorProviderArtifactDescriptor provider = imported.orElseThrow(() ->
            new IllegalStateException("pinned AsyncAPI operations have no matching Connector provider manifest"));
        if (provider.provider().version().major() != 1) {
            throw new IllegalStateException("pinned AsyncAPI operations require asyncapi.client provider major version 1");
        }
        Map<String, ConnectorOperationDescriptor> descriptors = new HashMap<>();
        Set<String> referencedMappings = new HashSet<>();
        provider.operations().forEach(operation -> descriptors.put(
            operation.kind().value() + ":" + operation.id() + ":" + operation.majorVersion(), operation));
        for (AsyncApiOperationPin pin : pins.operations()) {
            ConnectorOperationDescriptor descriptor = Optional.ofNullable(descriptors.remove(pin.identity())).orElseThrow(() ->
                new IllegalStateException("pinned AsyncAPI operation is absent from Connector metadata: " + pin.identity()));
            var contract = descriptor.typeContract().orElseThrow(() ->
                new IllegalStateException("pinned AsyncAPI operation has no canonical type contract: " + pin.identity()));
            if (!pin.inputType().equals(contract.inputType())
                || !Optional.of(pin.outputType()).equals(contract.outputType())) {
                throw new IllegalStateException("pinned AsyncAPI operation type contract disagrees with Connector metadata: "
                    + pin.identity());
            }
            if (!descriptor.commandCapabilities().orElseThrow().equals(pin.commandCapabilities())) {
                throw new IllegalStateException("pinned AsyncAPI Command capabilities disagree with Connector metadata: "
                    + pin.identity());
            }
            referencedMappings.add(pin.payloadMappingKey());
            referencedMappings.add(pin.acknowledgement().mappingKey());
            pin.reply().ifPresent(r -> referencedMappings.add(r.payloadMappingKey()));
        }
        if (!descriptors.isEmpty()) {
            throw new IllegalStateException("Connector metadata contains an AsyncAPI operation absent from private pins: "
                + descriptors.keySet().stream().sorted().findFirst().orElseThrow());
        }
        bindings.bindings().stream().map(AsyncApiOperationRepresentationBinding::mappingKey)
            .filter(mappingKey -> !referencedMappings.contains(mappingKey)).findFirst().ifPresent(mappingKey -> {
                throw new IllegalStateException(
                    "compiler-resolved AsyncAPI mapping is not referenced by an immutable operation pin: " + mappingKey);
            });
    }

    private static CompletionStage<CommandOutcome<Object>> completedRetryable(String code) {
        return CompletableFuture.completedStage(new CommandOutcome.RetryableFailure<>(code, List.of()));
    }

    private static CompletionStage<CommandOutcome<Object>> completedTerminal(String code) {
        return CompletableFuture.completedStage(new CommandOutcome.TerminalFailure<>(code, List.of()));
    }

    private static CommandOutcome<Object> ambiguous(String code) {
        return new CommandOutcome.Ambiguous<>(code, CommandConfirmation.none(), Set.of(), List.of());
    }

    private record ActiveBinding(ConnectorRuntimeContext context, AsyncApiProviderConfiguration configuration) {
        private ActiveBinding {
            context = Objects.requireNonNull(context, "AsyncAPI runtime context must not be null");
            configuration = Objects.requireNonNull(configuration, "AsyncAPI provider configuration must not be null");
        }
    }
}
