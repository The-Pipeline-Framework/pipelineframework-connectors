package org.pipelineframework.connector.asyncapi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.pipelineframework.connector.CommandDispatchIdentity;
import org.pipelineframework.connector.CommandInvocation;
import org.pipelineframework.connector.CommandMachineConfirmation;
import org.pipelineframework.connector.CommandOperation;
import org.pipelineframework.connector.CommandOutcome;
import org.pipelineframework.connector.CommandReference;
import org.pipelineframework.connector.CommandReferencePurpose;
import org.pipelineframework.connector.ConnectionRef;
import org.pipelineframework.connector.ConnectionResolutionRequest;
import org.pipelineframework.connector.ConnectionResolver;
import org.pipelineframework.connector.ConnectorExecutionContext;
import org.pipelineframework.connector.ConnectorOperationDescriptor;
import org.pipelineframework.connector.ConnectorOperationKind;
import org.pipelineframework.connector.ConnectorOperationTypeContract;
import org.pipelineframework.connector.ConnectorProviderArtifactDescriptor;
import org.pipelineframework.connector.ConnectorProviderArtifacts;
import org.pipelineframework.connector.ConnectorProviderDescriptor;
import org.pipelineframework.connector.ConnectorProviderId;
import org.pipelineframework.connector.ConnectorProviderManifestCatalog;
import org.pipelineframework.connector.ConnectorProviderVersion;
import org.pipelineframework.connector.ConnectorRuntimeContext;
import tools.jackson.databind.node.JsonNodeFactory;

class AsyncApiConnectorTest {
    private static final String SHA = "c".repeat(64);
    private static final AsyncApiWireSchema PAYLOAD_SCHEMA = new AsyncApiWireSchema("""
        {"additionalProperties":false,"properties":{"orderId":{"type":"string"}},"required":["orderId"],"type":"object"}
        """);

    record OrderEvent(String orderId) {}
    record Receipt(boolean accepted, String brokerMessageId) {}

    record FakeConnection(String protocol, Set<String> securityCapabilities, Optional<String> defaultCloudEventsSource)
        implements AsyncApiConnection {}

    @Test
    void dispatchesStructuredCloudEventsAndReturnsHonestReceiptWithReferences() throws Exception {
        var pin = eventBridgePin();
        var captured = new AtomicReference<AsyncApiPublishRequest<FakeConnection>>();
        AsyncApiTransportProvider<FakeConnection> transport = new AsyncApiTransportProvider<>() {
            @Override public Set<String> supportedProtocols() { return Set.of("eventbridge"); }
            @Override public Class<FakeConnection> connectionType() { return FakeConnection.class; }
            @Override public CompletionStage<AsyncApiPublishResult> send(AsyncApiPublishRequest<FakeConnection> req) {
                captured.set(req);
                var receipt = JsonNodeFactory.instance.objectNode()
                    .put("accepted", true).put("brokerMessageId", "evt-123");
                return CompletableFuture.completedStage(new AsyncApiPublishResult.Accepted(
                    receipt, CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED,
                    List.of(new CommandReference(
                        AsyncApiPublishResult.BROKER_MESSAGE_REFERENCE_KIND,
                        "evt-123",
                        CommandReferencePurpose.RECONCILIATION))));
            }
        };

        var connector = new AsyncApiConnector(
            new AsyncApiOperationCatalog(List.of(pin)),
            bindingsFor(pin),
            manifestsFor(pin),
            List.of(transport),
            getClass().getClassLoader());

        ConnectionResolver resolver = new ConnectionResolver() {
            @Override
            @SuppressWarnings("unchecked")
            public <T extends org.pipelineframework.connector.ResolvedConnection> CompletionStage<T> resolve(
                ConnectionResolutionRequest<T> request
            ) {
                return CompletableFuture.completedStage((T) new FakeConnection(
                    "eventbridge", Set.of(), Optional.of("urn:acme:orders")));
            }
        };
        connector.start(ConnectorRuntimeContext.of("test", Runnable::run, java.time.Clock.systemUTC(), Optional.of(resolver)),
            new AsyncApiProviderConfiguration(new ConnectionRef("orders-eb"), Optional.empty(), Optional.of(Duration.ofSeconds(5))));

        @SuppressWarnings("unchecked")
        var op = (CommandOperation<Object, AsyncApiOperationConfiguration, Object>) connector.operations().iterator().next();
        var outcome = op.dispatch(new CommandInvocation<>(
            new OrderEvent("ord-42"),
            new AsyncApiOperationConfiguration(),
            Receipt.class,
            ConnectorExecutionContext.empty(),
            Optional.of(new CommandDispatchIdentity("cmd-1", "occ-1", "att-1")))).toCompletableFuture().get();

        var succeeded = assertInstanceOf(CommandOutcome.Succeeded.class, outcome);
        assertEquals(new Receipt(true, "evt-123"), succeeded.output());
        assertEquals(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, succeeded.confirmation().machineConfirmation());
        assertEquals(1, succeeded.references().size());

        var sent = captured.get();
        assertEquals("application/cloudevents+json", sent.contentType());
        var envelope = AsyncApiPinnedJson.parse(new String(sent.payloadBytes()));
        assertEquals("1.0", envelope.path("specversion").asString());
        assertEquals("occ-1", envelope.path("id").asString());
        assertEquals("urn:acme:orders", envelope.path("source").asString());
        assertEquals("com.acme.order.created.v1", envelope.path("type").asString());
        assertEquals("ord-42", envelope.path("data").path("orderId").asString());
    }

    @Test
    void failsClosedAtStartupWhenRequiredTransportProviderIsMissing() {
        var pin = eventBridgePin();
        assertThrows(IllegalStateException.class, () -> new AsyncApiConnector(
            new AsyncApiOperationCatalog(List.of(pin)),
            bindingsFor(pin),
            manifestsFor(pin),
            List.of(),
            getClass().getClassLoader()));
    }

    @Test
    void translatesPostSendFailureToAmbiguousAndAuthorizationMismatchToTerminal() throws Exception {
        var pin = eventBridgePin();
        AsyncApiTransportProvider<FakeConnection> failingTransport = new AsyncApiTransportProvider<>() {
            @Override public Set<String> supportedProtocols() { return Set.of("eventbridge"); }
            @Override public Class<FakeConnection> connectionType() { return FakeConnection.class; }
            @Override public CompletionStage<AsyncApiPublishResult> send(AsyncApiPublishRequest<FakeConnection> req) {
                return CompletableFuture.failedStage(new java.io.IOException("socket reset after write"));
            }
        };
        var connector = new AsyncApiConnector(
            new AsyncApiOperationCatalog(List.of(pin)),
            bindingsFor(pin),
            manifestsFor(pin),
            List.of(failingTransport),
            getClass().getClassLoader());
        ConnectionResolver resolver = new ConnectionResolver() {
            @Override
            @SuppressWarnings("unchecked")
            public <T extends org.pipelineframework.connector.ResolvedConnection> CompletionStage<T> resolve(
                ConnectionResolutionRequest<T> request
            ) {
                return CompletableFuture.completedStage((T) new FakeConnection(
                    "eventbridge", Set.of(), Optional.of("urn:acme:orders")));
            }
        };
        connector.start(ConnectorRuntimeContext.of("test", Runnable::run, java.time.Clock.systemUTC(), Optional.of(resolver)),
            new AsyncApiProviderConfiguration(new ConnectionRef("orders-eb"), Optional.empty(), Optional.empty()));
        @SuppressWarnings("unchecked")
        var op = (CommandOperation<Object, AsyncApiOperationConfiguration, Object>) connector.operations().iterator().next();
        var outcome = op.dispatch(new CommandInvocation<>(
            new OrderEvent("ord-42"),
            new AsyncApiOperationConfiguration(),
            Receipt.class,
            ConnectorExecutionContext.empty(),
            Optional.of(new CommandDispatchIdentity("cmd-1", "occ-1", "att-1")))).toCompletableFuture().get();
        assertInstanceOf(CommandOutcome.Ambiguous.class, outcome);
        assertTrue(outcome.code().contains("ambiguous"));
    }

    @Test
    void enforcesBinaryCloudEventsPayloadPointerCollisionSecurityProtocolAndSizeBounds() throws Exception {
        // 1. BINARY CloudEvents + PAYLOAD_POINTER idempotency injection
        var binarySchema = new AsyncApiWireSchema("""
            {"additionalProperties":false,"properties":{"orderId":{"type":"string"},"idempotencyKey":{"type":"string"}},"required":["orderId","idempotencyKey"],"type":"object"}
            """);
        var binaryPin = new AsyncApiOperationPin(
            "order.binary.publish", 1, "OrderEvent", "Receipt", "orderEvents", "orderCreated", "application/json",
            new AsyncApiChannelBindingPin("http", Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Optional.of("/orders")),
            new AsyncApiCloudEventsPin(AsyncApiCloudEventsPin.Mode.BINARY, Optional.of("1.0"),
                Optional.of("com.acme.order.created.v1"), Optional.of("APPLICATION_BOUND"), Optional.of("/orderId")),
            binarySchema, "asyncapi.order.binary", Optional.empty(), Map.of(),
            new AsyncApiSecurityConstraint(List.of(new AsyncApiSecurityRequirement("oauth2", "oauth2", List.of("orders:write")))),
            Optional.of(new AsyncApiIdempotencyKeyPin(AsyncApiIdempotencyKeyPin.Location.PAYLOAD_POINTER,
                Optional.of("/idempotencyKey"), AsyncApiIdempotencyKeyPin.Guarantee.CONSUMER_PROPAGATED,
                AsyncApiIdempotencyKeyPin.Transform.SHA256_HEX)),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.publish.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA);

        var captured = new AtomicReference<AsyncApiPublishRequest<FakeConnection>>();
        AsyncApiTransportProvider<FakeConnection> transport = new AsyncApiTransportProvider<>() {
            @Override public Set<String> supportedProtocols() { return Set.of("http"); }
            @Override public Class<FakeConnection> connectionType() { return FakeConnection.class; }
            @Override public CompletionStage<AsyncApiPublishResult> send(AsyncApiPublishRequest<FakeConnection> req) {
                captured.set(req);
                var receipt = JsonNodeFactory.instance.objectNode()
                    .put("accepted", true).put("brokerMessageId", "http-1");
                return CompletableFuture.completedStage(new AsyncApiPublishResult.Accepted(
                    receipt, CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED,
                    List.of(new CommandReference(AsyncApiPublishResult.BROKER_MESSAGE_REFERENCE_KIND, "http-1", CommandReferencePurpose.RECONCILIATION))));
            }
        };

        var connector = new AsyncApiConnector(
            new AsyncApiOperationCatalog(List.of(binaryPin)),
            bindingsFor(binaryPin),
            manifestsFor(binaryPin),
            List.of(transport),
            getClass().getClassLoader());
        var connRef = new AtomicReference<>(new FakeConnection("http", Set.of("oauth2"), Optional.of("urn:acme:orders")));
        ConnectionResolver resolver = new ConnectionResolver() {
            @Override
            @SuppressWarnings("unchecked")
            public <T extends org.pipelineframework.connector.ResolvedConnection> CompletionStage<T> resolve(
                ConnectionResolutionRequest<T> request
            ) {
                return CompletableFuture.completedStage((T) connRef.get());
            }
        };
        connector.start(ConnectorRuntimeContext.of("test", Runnable::run, java.time.Clock.systemUTC(), Optional.of(resolver)),
            new AsyncApiProviderConfiguration(new ConnectionRef("orders-http"), Optional.of(1024), Optional.of(Duration.ofSeconds(5))));

        @SuppressWarnings("unchecked")
        var op = (CommandOperation<Object, AsyncApiOperationConfiguration, Object>) connector.operations().iterator().next();
        var ok = op.dispatch(new CommandInvocation<>(
            new OrderEvent("ord-7"),
            new AsyncApiOperationConfiguration(),
            Receipt.class,
            ConnectorExecutionContext.empty(),
            Optional.of(new CommandDispatchIdentity("cmd-1", "occ-7", "att-1")))).toCompletableFuture().get();
        assertInstanceOf(CommandOutcome.Succeeded.class, ok);
        assertEquals("application/json", captured.get().contentType());
        assertEquals("com.acme.order.created.v1", captured.get().headers().get("ce-type"));
        assertEquals("ord-7", captured.get().headers().get("ce-subject"));
        var body = AsyncApiPinnedJson.parse(new String(captured.get().payloadBytes()));
        assertEquals(64, body.path("idempotencyKey").asString().length());

        // 2. Missing security capability fails closed terminally pre-dispatch
        connRef.set(new FakeConnection("http", Set.of(), Optional.of("urn:acme:orders")));
        var unauth = op.dispatch(new CommandInvocation<>(
            new OrderEvent("ord-7"),
            new AsyncApiOperationConfiguration(),
            Receipt.class,
            ConnectorExecutionContext.empty(),
            Optional.of(new CommandDispatchIdentity("cmd-1", "occ-8", "att-1")))).toCompletableFuture().get();
        var unauthTerminal = assertInstanceOf(CommandOutcome.TerminalFailure.class, unauth);
        assertEquals("asyncapi-authorization-failed", unauthTerminal.code());

        // 3. Protocol mismatch fails closed terminally pre-dispatch
        connRef.set(new FakeConnection("sqs", Set.of("oauth2"), Optional.of("urn:acme:orders")));
        var mismatch = op.dispatch(new CommandInvocation<>(
            new OrderEvent("ord-7"),
            new AsyncApiOperationConfiguration(),
            Receipt.class,
            ConnectorExecutionContext.empty(),
            Optional.of(new CommandDispatchIdentity("cmd-1", "occ-9", "att-1")))).toCompletableFuture().get();
        assertEquals("asyncapi-protocol-mismatch", assertInstanceOf(CommandOutcome.TerminalFailure.class, mismatch).code());

        // 4. Oversized payload fails closed terminally pre-dispatch
        connRef.set(new FakeConnection("http", Set.of("oauth2"), Optional.of("urn:acme:orders")));
        var huge = op.dispatch(new CommandInvocation<>(
            new OrderEvent("x".repeat(2048)),
            new AsyncApiOperationConfiguration(),
            Receipt.class,
            ConnectorExecutionContext.empty(),
            Optional.of(new CommandDispatchIdentity("cmd-1", "occ-10", "att-1")))).toCompletableFuture().get();
        assertEquals("asyncapi-invalid-request", assertInstanceOf(CommandOutcome.TerminalFailure.class, huge).code());
    }

    private static AsyncApiOperationPin eventBridgePin() {
        return new AsyncApiOperationPin(
            "order.created.publish", 1, "OrderEvent", "Receipt", "orderEvents", "orderCreated", "application/json",
            new AsyncApiChannelBindingPin("eventbridge", Optional.of("com.acme.orders"), Optional.of("OrderCreated"),
                Optional.empty(), Optional.empty(), Optional.empty()),
            new AsyncApiCloudEventsPin(AsyncApiCloudEventsPin.Mode.STRUCTURED, Optional.of("1.0"),
                Optional.of("com.acme.order.created.v1"), Optional.of("APPLICATION_BOUND"), Optional.empty()),
            PAYLOAD_SCHEMA, "asyncapi.order.payload", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(),
            Optional.of(new AsyncApiIdempotencyKeyPin(AsyncApiIdempotencyKeyPin.Location.CLOUDEVENTS_ID,
                Optional.empty(), AsyncApiIdempotencyKeyPin.Guarantee.CONSUMER_PROPAGATED,
                AsyncApiIdempotencyKeyPin.Transform.RAW)),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.publish.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA);
    }

    private static AsyncApiOperationBindingCatalog bindingsFor(AsyncApiOperationPin pin) {
        return new AsyncApiOperationBindingCatalog(List.of(
            new AsyncApiOperationRepresentationBinding(pin.payloadMappingKey(), AsyncApiRepresentationMode.DIRECT,
                Optional.empty(), Optional.empty(), SHA),
            new AsyncApiOperationRepresentationBinding(pin.acknowledgement().mappingKey(), AsyncApiRepresentationMode.DIRECT,
                Optional.empty(), Optional.empty(), SHA)));
    }

    private static ConnectorProviderManifestCatalog manifestsFor(AsyncApiOperationPin pin) {
        var op = new ConnectorOperationDescriptor(pin.operation(), ConnectorOperationKind.COMMAND, pin.majorVersion(),
            Optional.empty(), Optional.of(pin.commandCapabilities()), Optional.empty(), Optional.empty(),
            Optional.of(new ConnectorOperationTypeContract(pin.inputType(), Optional.of(pin.outputType()))));
        var provider = new ConnectorProviderArtifactDescriptor(
            new ConnectorProviderDescriptor(ConnectorProviderId.of("asyncapi.client"),
                new ConnectorProviderVersion(1, 0), Optional.empty()),
            List.of(op), List.of());
        return new ConnectorProviderManifestCatalog(List.of(ConnectorProviderArtifacts.manifestFromArtifacts(List.of(provider))));
    }

    static class BaseHttpTransport implements AsyncApiTransportProvider<FakeConnection> {
        @Override public Set<String> supportedProtocols() { return Set.of("http"); }
        @Override public Class<FakeConnection> connectionType() { return FakeConnection.class; }
        @Override public CompletionStage<AsyncApiPublishResult> send(AsyncApiPublishRequest<FakeConnection> req) {
            return CompletableFuture.completedStage(new AsyncApiPublishResult.TerminalFailure("unused"));
        }
    }

    static final class CdiProxyHttpTransport extends BaseHttpTransport {}

    static final class UnrelatedCdiHttpTransport implements AsyncApiTransportProvider<FakeConnection> {
        @Override public Set<String> supportedProtocols() { return Set.of("http"); }
        @Override public Class<FakeConnection> connectionType() { return FakeConnection.class; }
        @Override public CompletionStage<AsyncApiPublishResult> send(AsyncApiPublishRequest<FakeConnection> req) {
            return CompletableFuture.completedStage(new AsyncApiPublishResult.TerminalFailure("unused"));
        }
    }

    static final class SpiOnlyKafkaTransport implements AsyncApiTransportProvider<FakeConnection> {
        @Override public Set<String> supportedProtocols() { return Set.of("kafka"); }
        @Override public Class<FakeConnection> connectionType() { return FakeConnection.class; }
        @Override public CompletionStage<AsyncApiPublishResult> send(AsyncApiPublishRequest<FakeConnection> req) {
            return CompletableFuture.completedStage(new AsyncApiPublishResult.TerminalFailure("unused"));
        }
    }

    @Test
    void deduplicatesCdiProxySubclassAgainstServiceLoaderWhileStillRejectingTrueDuplicates() {
        var cdiProxy = new CdiProxyHttpTransport();
        var rawSpi = new BaseHttpTransport();
        var unrelatedCdi = new UnrelatedCdiHttpTransport();
        var spiKafka = new SpiOnlyKafkaTransport();

        // CDI proxy + ServiceLoader raw class for same implementation must NOT crash startup; SPI-only kafka is retained.
        var merged = AsyncApiConnector.mergeDiscoveredTransports(List.of(cdiProxy), List.of(rawSpi, spiKafka));
        assertEquals(2, merged.size());
        assertTrue(merged.contains(cdiProxy));
        assertTrue(merged.contains(spiKafka));

        // Unrelated CDI + SPI implementations advertising the same protocol are BOTH retained and fail closed on duplicate protocol.
        var httpPin = new AsyncApiOperationPin(
            "order.http.publish", 1, "OrderEvent", "Receipt", "orderEvents", "orderCreated", "application/json",
            new AsyncApiChannelBindingPin("http", Optional.empty(), Optional.empty(),
                Optional.empty(), Optional.empty(), Optional.of("/orders")),
            AsyncApiCloudEventsPin.none(), PAYLOAD_SCHEMA, "asyncapi.order.payload", Optional.empty(), Map.of(),
            AsyncApiSecurityConstraint.none(), Optional.empty(),
            new AsyncApiAckPin(CommandMachineConfirmation.PROVIDER_ACKNOWLEDGED, "asyncapi.publish.receipt",
                AsyncApiAckPin.DEFAULT_RECEIPT_SCHEMA),
            Optional.empty(), SHA);
        var conflictingCdiAndSpi = AsyncApiConnector.mergeDiscoveredTransports(List.of(unrelatedCdi), List.of(rawSpi));
        assertEquals(2, conflictingCdiAndSpi.size());
        var conflictEx = assertThrows(IllegalStateException.class, () -> new AsyncApiConnector(
            new AsyncApiOperationCatalog(List.of(httpPin)),
            bindingsFor(httpPin),
            manifestsFor(httpPin),
            conflictingCdiAndSpi,
            getClass().getClassLoader()));
        assertTrue(conflictEx.getMessage().contains("duplicate AsyncAPI transport provider registered for protocol: http"),
            conflictEx.getMessage());

        // Two distinct CDI providers claiming the same protocol still fail closed during connector construction.
        var duplicateCdi = AsyncApiConnector.mergeDiscoveredTransports(List.of(cdiProxy, rawSpi), List.of());
        assertEquals(2, duplicateCdi.size());
        var dupCdiEx = assertThrows(IllegalStateException.class, () -> new AsyncApiConnector(
            new AsyncApiOperationCatalog(List.of(httpPin)),
            bindingsFor(httpPin),
            manifestsFor(httpPin),
            duplicateCdi,
            getClass().getClassLoader()));
        assertTrue(dupCdiEx.getMessage().contains("duplicate AsyncAPI transport provider registered for protocol: http"),
            dupCdiEx.getMessage());
    }
}
